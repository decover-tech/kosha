# Features

This is the feature reference that used to live in the README: query behavior,
indexing, analyzers, late interaction, native embedding, and namespace sharding.
HTTP routes, exports, schema changes, and authorization are linked below.

- [HTTP API](http-api.md)
- [Exports](exports.md)
- [Schema evolution](schema.md)
- [Authorization and durability](auth.md)

## Supported features

### Query

| Feature | Notes |
| --- | --- |
| BM25 lexical search | `k1` / `b` tunable per request: `bm25_params: {"k1": 2.0, "b": 0.3}` on `POST /search`, `k1=` / `b=` on `GET /search`. Either may be omitted and falls back to the segment's build-time value (1.2 / 0.75 unless built otherwise). `k1` must be ≥ 0 and `b` in [0, 1]; anything else (or non-numeric) is a 400. WAND pruning bounds are recomputed for the request's values, so results match exhaustive scoring. `k3` is not supported. IDF and `avgdl` are namespace-level (summed over all segments), so a document scores the same whichever segment holds it; `bm25_params: {"stats": "segment"}` / `bm25_stats=segment` (or `KOSHA_BM25_STATS=segment` server-wide) switches back to per-segment statistics for debugging. Wildcard queries use per-segment statistics |
| `operator: and` / `or` | AND (default) requires every query term; OR scores the union |
| Multi-field BM25 (`fields`) | `"fields": ["title^2", "content"]` restricts `query_text` to those `Text` fields (`GET /search?...&fields=title^2,content`). Each field has its own postings, document lengths and statistics (`N` = documents with the field, `avgdl` = its mean length, namespace-level like the combined index), and a hit scores `Σ boost × BM25_field` — Elasticsearch `multi_match` `most_fields`, turbopuffer `Sum` of per-attribute BM25. With AND every query term must match in at least one of the listed fields. `_all` names the combined index of every `Text` field and may be mixed in (`["title^3", "_all"]`). Each field reads the query with the analyzer it was indexed with. Boosts must be > 0; field patterns (`title*`) are not supported. Field queries take an exhaustive per-field path, not block-max WAND (~2 ms vs ~0.3 ms warm for a 10k-hit term on 100k docs, `cargo bench -p kosha-query --bench field_bm25`); rare terms cost the same. See [Per-field indexes](#per-field-indexes) for segments written before this existed |
| Block-max WAND | Skip-list postings, rarest-first probe ordering, leapfrog AND join; one top-k floor shared across segments, visited highest score ceiling first, with segments that cannot reach the page skipped |
| `match_phrase` | Positional postings, configurable `slop`. Matches only inside one field: `field` (or a `fields` list, any one of them) restricts it, and `_all` / `*` / no field means any single `Text` field. A phrase never spans two fields or two values of a multi-valued field, at any slop. A word a `stop` filter removed still counts as a position, so `"state of the art"` matches across the removed stopwords and `"state art"` does not. With `"last_as_prefix": true` (OpenSearch `match_phrase_prefix`, #945), the last phrase token expands as a prefix up to `max_expansions` (default 50, max 1024) per segment and surfaces `prefix_expansions_truncated` when capped |
| `match_bool_prefix` | Scored search-as-you-type (#945): `"match_bool_prefix": {"fields": ["title^3", "description"], "query": "spicy ram", "operator": "and", "fuzziness": "AUTO", "prefix_length": 1, "max_expansions": 50}`. Leading tokens score with namespace-level BM25 while the final token expands as a prefix (optionally fuzzy via Levenshtein/OSA trie walk, `fuzziness` = `0`/`1`/`2`/`"auto"`/`"auto:low,high"`), capped per segment at `max_expansions` (default 50, max 1024; exact term always kept first, remainder ranked by posting size proxy). When any segment caps expansions, the response sets `prefix_expansions_truncated: true` (and `kosha.prefix_expansions_truncated` on OpenSearch routes). On fields whose terminal index filter is `edge_ngram` covering the prefix length, non-fuzzy prefix queries take an exact single-term fast path with zero dictionary scan. Single-slot prefix queries use a block-max top-k path (`cargo bench -p kosha-query --bench type_ahead_1m`; 1M docs across 8 v9 blocked segments, warm p50 / p99: `match_bool_prefix` 1-/2-/3-char 12.9 / 3.6 / 10.2 ms p50, 2-word + 1-char 18.6 ms, fuzzy 1-edit 7.2 ms; `edge_ngram` 1-/2-/3-char 2.2 / 2.4 / 2.4 ms; `match_phrase` `last_as_prefix` 9.2–10.7 ms) |
| Prefix completions (`/complete`) | `POST /v1/namespaces/{ns}/complete` (#945) returns up to `size` (default 10, max 100) distinct live values of a filterable `Keyword` or short `Text` field starting with `prefix` (`case_insensitive: true` default), ranked by optional numeric `weight_field` (`weight_agg: "max"` default or `"sum"`, else live `doc_count`), with optional `filter` and strong/eventual consistency. Scans dictionary ranges directly on columnar filter columns without touching `doc_store.bin` (1M docs, 20k distinct values, warm p50: 1-char 12.5 ms, 2-char 2.0 ms, 3-char 2.0 ms, filtered 2-char 1.0 ms) |
| kNN recall | `POST /v1/namespaces/{ns}/_debug/recall` with `{"field", "num", "top_k", "num_candidates", "filter", "queries"}` runs `num` queries (default 20, at most 100; stored vectors sampled across segments unless `queries` is given) through the index and again with `knn.exact: true`, and answers `avg_recall`, `avg_ann_count`, `avg_exhaustive_count`. `KOSHA_RECALL_SAMPLE_RATE` samples live kNN searches into the `kosha_knn_recall_*` metrics (#805) |
| Sparse vectors | `SparseVector` fields hold `{"indices": [..], "values": [..]}` (indices unique, values finite). `sparse_knn: {"field", "indices", "values", "k", "filter"}` returns the `k` (default 10, at most 10,000) documents with the highest exact dot product; only documents sharing a dimension with the query are scored, and it cannot be combined with `knn` or `query_text` (#806) |
| Numeric ids, `Uuid`, `Uint` and `Bytes` fields | A document id may be a non-negative integer anywhere an id is accepted (`documents`, `columns.id`, `ids` filters, `/delete` `ids` and `items`, `/exists`, `/update`): it is stored as its decimal string, so `1` and `"1"` are the same document. A UUID id is a string id, matched exactly. On writes, `Uuid` values are stored as canonical lowercase hyphenated `Keyword`s and `Uint` values (0 to 9223372036854775807, the largest an integer filter column holds; larger values are a 400) as canonical `Integer`s, so filters, sorts and aggregations treat them as those types. `Bytes` values are base64 (standard or URL-safe, padded or not), stored and returned as standard padded base64, and never indexed: no filter, sort or aggregation sees them (#825) |
| Namespace pinning | `PATCH` / `POST /v1/namespaces/{ns}/metadata {"pinning": {"replicas": N}}` (admin key, 1 to 16 bounded by plan `max_pinned_replicas`; `0`/`null` unpins; `409 conflict` on pod disk over-commit; `GET` reads status + per-replica readiness) reserves dedicated warm query replicas in `k8s/components/pinned-pool` using rendezvous (HRW) placement. Pinned namespaces warm automatically without a query, are exempt from disk LRU eviction and warm budgets, pre-warm new flush/compaction segments before manifest switch (zero cold window), and release local cache on unpin. Shared pods route pinned searches to ready assigned replicas and fall back locally on outage (`kosha_pinned_fallback_total`). Hourly usage bills `pinned_byte_hours` (GB-hours, reconciled by `/v1/admin/usage/reconcile` and exported to Stripe); namespace stats expose `pinning.replicas`, `pinning.status`, `pinning.utilization`, and per-replica `replica_states` (#808) |
| Private networking | AWS PrivateLink (with PROXY protocol v2 + AWS VPCE ID TLV `0xEA`/subtype `0x01`, `KOSHA_PROXY_PROTOCOL` / `KOSHA_PRIVATE_LISTEN_ADDR`, `k8s/saas-privatelink`, Terraform VPC Endpoint Service module in `deploy/terraform/privatelink/`) and GCP PSC (`k8s/components/private-link`). Per-organization `network_policy: {private_only, allowed_vpce_ids}` (`GET`/`POST /v1/admin/orgs/{org}/network-policy`, audited and cached with bounded TTL) rejects public or non-allowlisted VPCE requests with `403 private_network_required`. See [docs/operations/privatelink.md](../operations/privatelink.md) (#807) |
| Configurable analyzers | Per-field `analyzer` and optional query-time `search_analyzer` in the namespace schema: `standard`, `standard@2` (Unicode), `keyword`, `lowercase`, `whitespace`, `cjk`, 19 language analyzers (`arabic` … `sinhala` … `tamil` … `turkish`), plus `lowercase` / `asciifolding` / `stop` / `stem` / `stop_<language>` / `stem_<language>` / `edge_ngram` / `synonym:<set>` filters. See [Analyzers](#analyzers) |
| User-defined synonyms | Tenant-scoped Solr-format synonym sets (`/v1/synonyms/{name}`, #947) attached at query time via `"synonym:<set>"` in `analyzer` or `search_analyzer` (and OpenSearch inline `synonym` / `synonym_graph` filters). Supports equivalent (`a, b, c`) and explicit one-way (`a => b`) rules, multi-word phrases (up to 6 tokens), blended-IDF scoring so synonyms never outscore direct matches, and live updates without reindexing. Works with BM25, multi-field queries, `match_phrase`, `fuzzy`, `match_bool_prefix`, and `match_phrase` `last_as_prefix`. |
| `wildcard` | Per-field pattern match, case-insensitive by default |
| `fuzzy` | Typo-tolerant term matching: `"fuzzy": {"field": "content", "value": "recieve", "fuzziness": 1}` finds `receive`. `fuzziness` is `0`, `1`, `2` or `"auto"` (default; Elasticsearch `AUTO:3,6`: exact below 3 characters, one edit up to 5, two from 6; `"auto:low,high"` moves the thresholds). An edit is an insertion, deletion, substitution or — with `transpositions` (default `true`) — a swap of adjacent characters. `prefix_length` (default 0) leading characters must match exactly and make expansion cheaper; `max_expansions` (default 50, at most 1024) caps the terms each token expands to per segment, nearest first, the exact term always kept. A non-exact match must leave a character of the shorter string untouched (`ox` never matches `o`). The value is analyzed with each segment's own analyzer and every token is expanded against that segment's sorted term dictionary (a Levenshtein-automaton walk that skips whole prefix ranges); several tokens combine with `operator` (AND by default). Scoring is tiered so **an exact match always outranks a one-edit match, which always outranks a two-edit one**: per token, `score = (2 − edits) + tf_norm` with `tf_norm ∈ (0, 1]` BM25's length-normalized tf saturation (namespace `avgdl`); no IDF, since expansions differ per segment. `field` (`""` / `_all` / `*` = every `Text` field) restricts it to one field's postings; segments written before per-field indexes answer from their combined index. Its own lexical query: not combinable with `query_text` / `fields` / `wildcard` / `match_phrase`, but can be the lexical leg of a hybrid request and takes `rank_by`. Segments are bloom-pruned for 0- and 1-edit tokens (see [Fuzzy bloom](#fuzzy-bloom)). Runs on an exhaustive path (no block-max WAND). On 1M docs x 30 words in 8 segments (1.08M distinct terms), warm: ~0.5–1 ms at 1 edit and ~3.5–4.5 ms at 2 edits for mid-frequency and rare words, ~10–14 ms when an expansion is a very frequent word (every posting is scored; the exact `query_text` WAND query takes 0.5 ms). The dictionary walk itself is ~0.2 ms per segment at 1 edit and ~2 ms at 2 edits (~0.3 ms with `prefix_length: 2`). Non-fuzzy queries are unchanged (`cargo bench -p kosha-query --bench fuzzy_expansion`) |
| kNN / ANN vector search | Cluster-and-posting on-disk vector index with centroid probing and triangle-inequality lower bounds; global probe budget; flat/HNSW fallback for older segments. Compaction merges the inputs' postings and repairs them with SPFresh's LIRE split / merge / reassign instead of re-clustering every vector (`KOSHA_VECTOR_COMPACTION=lire`, the default; `rebuild` re-clusters as before). Same on-disk format either way (#253) |
| Hybrid retrieval (RRF) | A lexical query (`query_text` / `wildcard` / `match_phrase` / `fuzzy`) plus a `knn` clause is fused with Reciprocal Rank Fusion, `score = Σ 1/(rank_constant + rank)`. Tune with `"rank": {"rrf": {"rank_window_size": 100, "rank_constant": 60}}` (Elasticsearch names and defaults: window = `max_results`, constant = 60; window must be ≥ `max_results`). Each retriever is ranked across the whole namespace before fusing: the lexical list is the best `rank_window_size` BM25 hits, the vector list the nearest `min(knn.k, rank_window_size)`. Vector-only hits are kept. Each hit returns the fused `score` plus `rank_details` (`lexical_rank` / `lexical_score` / `knn_rank` / `knn_score`). The fused list is at most `rank_window_size` long; `from` / `max_results`, `sort`, `collapse` and `search_after` (e.g. on `[_score desc, _id asc]`) apply within it. `total_hits` and aggregations count the lexical matches plus the vector window. Optional `"mode": "lexical" \| "semantic" \| "hybrid"` is checked against the clauses present |
| Batch search | `POST /v1/namespaces/{ns}/msearch` (beta) with `{"queries": [<search body>, ...]}` (1-64 bodies) runs the searches concurrently over one manifest snapshot and answers `{"responses": [{"status": 200, "result": <search response>} \| {"status": <code>, "error": <error body>}]}` in input order; one failing query does not fail the batch. `consistency` and `max_staleness_seconds` go on the batch body and apply to every query. Tenant admission counts the batch as N queries (N qps tokens and N concurrent-query slots) |
| Conditional writes | `POST /v1/namespaces/{ns}/documents` (upsert) and `/replace` (patch) take an optional `"condition"`: `{"field": "version", "op": "lt", "ref": "new"}` (`lt` / `lte` / `eq`) writes a document only when its latest committed version's (or active versioned tombstone's) `field` is `op` the incoming document's, `{"not_exists": true}` only when no live document has its id. A document with no live version and no active versioned tombstone is written under a comparison; one whose stored or incoming value is missing is skipped. Values compare as numbers when both parse as numbers, else as strings. Evaluated against the newest buffered or flushed version and active versioned tombstones under the namespace writer, with check and write/delete atomic between conditional writers; later documents in a batch see earlier applied ones. Failing documents are skipped, not errors: the response adds `"results": [{"id", "status": "applied" \| "skipped" \| "unchanged"}]` in request order and `indexed_count` counts the applied ones. Under `op: "lt"`, retrying an identical write at the exact same version reports `"unchanged"` (while a same-version write with different fields or any older version reports `"skipped"`). Replaying an older version is a no-op, so out-of-order writers converge on the highest version |
| Version-checked deletes | `POST /v1/namespaces/{ns}/delete` accepts `{"ids": [...], "versions": {"id": 7}, "condition": {"field": "version", "op": "lt" \| "lte" \| "eq", "ref": "new"}}` or `{"items": [{"id": "...", "version": 7}], "condition": {...}}` (as well as unconditional `{"ids": [...]}` or filter-based `{"filter": ...}`). Version-checked deletes share the conditional-write lock, return per-item `"results": [{"id", "status": "applied" \| "skipped" \| "unchanged"}]`, and persist versioned tombstones `(field, version, deleted_at_ms)` in the WAL and manifest even when no live document exists yet (so out-of-order deletes block stale upserts from resurrecting the ID). Tombstones are cleared by a newer write and pruned during compaction after `KOSHA_VERSIONED_TOMBSTONE_GRACE` (default `7d`; see [guarantees.md](../guarantees.md#conditional-writes-version-checked-deletes-and-tombstones)) |
| Column-oriented upserts | `POST /v1/namespaces/{ns}/documents` takes `{"columns": {"id": ["a", "b"], "title": ["x", null]}, "types": {"title": "Text"}}` instead of `documents`: one array per field, aligned by index, with a required `id` column of unique string ids and a type for every other column. A `null` cell leaves that field out of its document. The rows written, and the response, are exactly those of the same documents sent as rows; `condition` works the same way |
| Composite lexical ranking | `"rank_by": {"sum": [{"bm25": {"field": "title", "query": "breach notice"}, "weight": 2}, {"bm25": {"field": "body", "query": "breach notice"}}, {"filter": {"term": {"tier": "gold"}}, "weight": 0.5}]}` (or `"max": [...]`) scores each document by the sum or max of its clauses: a `bm25` clause is BM25 of its `query` (the field's analyzer, terms OR-ed) over that field's own postings, lengths and namespace statistics (`_all` / `*` = the combined index), times `weight` (default 1); a `filter` clause scores `weight` for every document it matches. Candidates are the documents any clause matches; the request `filter` still restricts them. Ties break by `_id` ascending. It is the request's lexical query: not combinable with `query_text`, `fields`, `wildcard`, `match_phrase`, `fuzzy` or `knn`; `sort` must be by `_score`. Up to 64 clauses. Segments written before per-field indexes contribute no `bm25` matches for named fields. When every clause is `bm25`, segments are pruned with block-max bounds (exact top-k); a `filter` clause scores every candidate. turbopuffer's `["Sum", [["title", "BM25", q], ...]]` |
| Weighted multi-query RRF | `"rank_by": {"rrf": {"queries": [...], "k": 60, "weights": [...], "rank_window_size": 100}}` fuses independent lexical and vector retrievers before paging. See [Weighted multi-query RRF](#weighted-multi-query-rrf). |
| Filters | `term`, `terms`, `range` (`gte`/`gt`/`lte`/`lt`), `exists`, `prefix`, `glob`, `regex`, `geo_distance`, `geo_bounding_box`, `geo_polygon`, the token filters `contains_tokens` / `contains_token_sequence` / `spans`, `nested`, `ids`, `bool` (`must` / `must_not` / `should` / `minimum_should_match`; OpenSearch's `filter` is accepted as `must`), `match_all`. Every clause composes inside `bool` and works in `filter`, `knn.filter` and `/delete`. An unknown or malformed clause is a 400, never a match-all. `exists` is `{"exists": {"field": "matterId"}}` and matches a document that has a value for the field in any column type: an empty string `""` is a value (as in OpenSearch), an empty list `[]`, a list of only nulls, or an absent field is not. The "missing" case is `{"bool": {"must_not": [{"exists": {"field": "matterId"}}]}}`. On a multi-valued field (a list, or a [nested path](#nested-attributes) with several values) a clause matches if ANY value does |
| `prefix` filter | `{"prefix": {"path": "/matters/2026/"}}`, or the long form `{"prefix": {"path": {"value": "/matters/2026/", "case_insensitive": true}}}`. Case-sensitive by default, like `term` (and unlike the `wildcard` query): `"ab"` matches `abc` and `ab`, not `a`, `xab` or `ABC`. A list value matches when any element does. The empty prefix matches exactly the documents `exists` matches. String fields only: a `prefix` on an `Integer`/`Float` field is a 400. Only `value` and `case_insensitive` are accepted in the long form. Evaluated by a scan of the segment's filter column (each distinct value once on a columnar segment), cached per segment; bloom filters cannot skip segments for it |
| `glob` filter (#585) | `{"glob": {"path": "/contracts/**/*.pdf"}}`, or the long form `{"glob": {"path": {"value": "/Contracts/*.PDF", "case_insensitive": true}}}`. Matches the whole value by character, gitignore-style: `*`, `?` and classes never cross `/`, a `**` component spans any number of directories, `[abc]`/`[!abc]` are classes, `{pdf,docx}` is alternation (not nested), `\` escapes. Case-sensitive by default; `case_insensitive` uses Unicode case folding. A list value matches when any element does. A malformed pattern, one over 4096 bytes, or a glob on an `Integer`/`Float` field is a 400. On a columnar segment only the dictionary range holding the pattern's literal prefix (`/contracts/` above) is tested, each distinct value once; a case-insensitive or leading-wildcard pattern tests the whole dictionary. Cached per segment; bloom filters cannot skip segments for it |
| `regex` filter (#813) | `{"regex": {"field": "path", "value": "^src/.*\\.rs$", "case_insensitive": false}}` (also accepts `{"regex": {"path": "^src/.*\\.rs$"}}` or `{"regex": {"title": {"value": "kosha\|tpuf", "case_insensitive": true}}}`). Rust `regex` syntax, unanchored (anchor with `^`/`$`), linear-time: look-around and backreferences are rejected. A list value matches when any element does. A malformed or unsupported pattern, one over `KOSHA_REGEX_MAX_LEN` (default 1024) bytes or past the 1 MiB compiled-size limit, or a regex on an `Integer`/`Float` or store-only (`indexed: false`) field is a 400 naming the field. Evaluated like `glob`: each distinct dictionary value once, and a `^`- or `\A`-anchored case-sensitive pattern only tests the dictionary range of its literal prefix (`src/` above). Bloom filters cannot skip segments for it |
| Vector distance metrics (#815) | Schema `embedding.distance_metric` (namespace-level `"embedding": {"distance_metric": "euclidean_squared"}` or per-field `"fields": {"emb": {"type": "vector", "embedding": {"distance_metric": "euclidean_squared"}}}`) selects `"cosine"` (default), `"euclidean_squared"`, or `"dot_product"`. Fixed at namespace creation (changing it on an existing namespace returns 400). Euclidean and dot-product columns store raw (unnormalized) vectors and centroids, run native L2 / inner-product SPFresh clustering, probing, exact scans (`knn.exact`), and quantized (i8 with stored squared norms, RaBitQ with stored centroid projections, f16) scoring with full-precision rescoring, and record `distance_metric` in each segment footer (segments without it default to `cosine`; compaction preserves the metric and rejects mixed-metric merges). Euclidean kNN returns `_score = 1 / (1 + d²)` (higher is better, monotone in `(0, 1]`) and raw squared distance in `distance` (`_distance` in OpenSearch). Query-time `"knn": {"scoring": "euclidean_squared"}` also works over legacy cosine-indexed columns by rescoring a wider shortlist from `doc_vectors.bin` |
| Store-only fields (`indexed: false`) | A schema field with `"indexed": false` is kept in the doc store and returned with its hits, but gets no postings (combined or per-field), no filter column, no bloom entry and no vector index, so it costs no index space. Naming it in `filter`, `knn.filter`, `fields`, `match_phrase`, `wildcard`, `fuzzy`, `knn`, a sort, `collapse`, `limit_per`, `rank_by`, an aggregation or a `/delete` filter is a 400, not zero hits; its text is not in `query_text` / `_all` either. Applies to segments written after the schema change (flushes and compactions); segments written before keep what they indexed. `x.keyword` / `x.raw` of a store-only `x` are store-only too. A field that leaves `indexed` out is indexed. Schemas set from this release on carry `"honours_indexed": true`; a schema stored before it has `indexed: false` filled in as the proto default on fields that were always indexed, so it is ignored there, and a schema `PUT` that repeats such a stored `false` drops it (set it again once the schema has the marker to make that field store-only) |
| Token filters (`contains_tokens`, `contains_token_sequence`) | Filter on a `Text` field's indexed tokens, combinable with every other clause inside `bool` (including `must_not` and `should` with `minimum_should_match`) and inside `knn.filter`. `{"contains_tokens": {"field": "body", "tokens": ["breach", "contract"], "mode": "all"}}` needs every token (`"mode": "any"`: at least one); with `"last_as_prefix": true` the last token matches every indexed term starting with it (at most 50,000 terms per segment, else a 400). `{"contains_token_sequence": {"field": "body", "tokens": ["new", "york"]}}` needs the tokens at consecutive positions inside one value: like `match_phrase` at slop 0, never across two values or two fields. **Tokens are matched as indexed terms, not analyzed**: send them the way the field's analyzer wrote them (lower-cased by `standard`; a field with the `whitespace` analyzer stores exactly what was sent, which suits pre-tokenized text). `field` reads that field's own postings; `_all` / `*` reads the combined index. A segment written before [per-field indexes](#per-field-indexes) answers a field clause from its combined index (so it may match the token in another field, and a sequence may join two values, as `match_phrase` does there). Unlike the lexical queries these do not score. Answered from postings, not filter columns: the query node fetches the tokens' posting ranges with the query's own (a `last_as_prefix` clause fetches whole shards, like `wildcard`). Work in `filter`, `knn.filter` and `/delete` like every filter clause |
| Multiple vector columns | A namespace can hold several `Vector` fields (e.g. a 384-dim `title_emb` and a 1536-dim `body_emb`); each segment builds one index per field and `knn.field` picks the one searched. Each field has one dimension per namespace, fixed by the first vector written to it: a document whose vector disagrees is rejected with a 400, and so is a `knn` naming a field no segment indexes or a query vector of the wrong dimension. Segments written before this change keep serving any `knn.field` from their single index, unless their `doc_vectors.bin` names exactly one field (#204) |
| i8 vector quantization | `KOSHA_VECTOR_QUANTIZATION=i8` (or per field, `KOSHA_VECTOR_QUANTIZATION_FIELDS=body_emb:i8,title_emb:f32`) stores each segment's ANN posting entries as one f32 scale plus `dim` signed bytes instead of `dim` f32s: `vector.idx`, the bytes a cold kNN hydrates and the warm posting cache all shrink ~4x (measured 3.96x at 768 dims). The probe scores with an i8 dot product, then rescores its best `k * KOSHA_VECTOR_RESCORE_FACTOR` candidates (default 4, `0` disables) with the full-precision vectors in `doc_vectors.bin`, so final scores are exact cosine. f32 and i8 segments mix freely in a namespace. Default `f32`; see the rollout note below (#210) |
| Late-interaction (ColBERT-style) vectors | A `Vector` field whose value is a bag of token vectors (`[[f32; dim]; n]`) is indexed for MaxSim: `"knn": {"field": "tokens", "vectors": [[...], [...]], "k": 10}` scores `Σ over query tokens of max cosine over the document's tokens`. See [Late interaction](#late-interaction) |
| Native embedding | A vector field may declare `"embedding": {"model", "dims", "distance_metric", "provider"}` in the namespace schema; the server then embeds text sent for it and `"knn": {"field": "emb", "query_text": "..."}` with that model (local ONNX, OpenAI-compatible HTTP, or a deterministic mock). Changing the model of an indexed field is a 409. See [Native embedding](#native-embedding) |
| kNN-scoped filters | `knn.filter` restricts only the vector list; the top-level `filter` restricts both the lexical and the vector list. A filter is not a retriever: `knn` with a top-level `filter` and no lexical query is the same search as that filter in `knn.filter` (same hits, scores, `total_hits` and aggregations) |
| Filtered kNN | Filters are applied inside the probe, and a filtered kNN always returns `min(k, documents passing)` hits. When at most 50,000 documents pass namespace-wide (`KOSHA_KNN_EXACT_THRESHOLD`; `0` disables), every passing document's vector is scored exactly instead of probing centroids, so recall is 1.0. A segment where at most 1% of documents pass (`KOSHA_KNN_EXACT_FRACTION`) is searched exactly too. Otherwise the global probe budget is widened by the inverse of the filter's selectivity (at most 8x, `KOSHA_KNN_FILTER_BUDGET_MAX_SCALE`). The response reports `knn_mode` (`ann` / `exact` / `mixed`) and `knn_filtered_candidates` (documents passing the filter). Unfiltered kNN is unchanged and reports `ann` |
| Sorting | Multi-field `sort` over stored fields, [nested dotted paths](#nested-attributes), `_geo_distance`, `_score`, and `_id`. When `sort` is set, each hit includes a `"sort"` array with its sort values in key order (e.g. the computed distance for `_geo_distance`, or `null` when missing). A multi-valued field sorts by its smallest value for `asc` and its largest for `desc` (Elasticsearch's default `mode`) |
| Pagination | `from` / `max_results`, and an OpenSearch-style `search_after` cursor |
| Result diversification | `"limit_per": {"field": "author", "max": 2}` returns at most `max` hits per distinct value of a keyword field. The cap is applied while the result list is collected, so a page is filled from the next-best groups instead of coming back short; documents without the field are not capped. `collapse: {"field": ...}` is the one-per-group case (and groups missing values together); the two cannot be combined. `search_after` and `from` resume the same capped list, so no document repeats and a group spent on an earlier page is never refilled. `total_hits` and aggregations count matching documents before the cap (a pure kNN request reports its neighbour set, which is the diversified one). Works for BM25, kNN (diversity is found within the probed `num_candidates`) and hybrid, where each retriever's list is diversified before fusion and `rank_details` ranks are positions in those lists |
| Score modifiers | `rank_by` blends attributes into the score: `field_value` (`modifier(factor × value)`, Elasticsearch `field_value_factor` modifiers) and `decay` (`linear` / `exp` / `gauss` around an `origin`, with `scale`, `offset`, `decay`) over `Integer`, `Float`, `Date` and `GeoPoint` fields, each with a `weight`. Functions combine by `score_mode` (`sum` default, `multiply`, `avg`, `max`, `min`) and apply to the text score by `boost_mode` (`multiply` default: `text_weight × score × F`; `sum`: `text_weight × score + F`; `replace`: `F`). A decay's `origin` picks its axis: a number (numeric field), a date or `"now"` (scale like `"30d"`), or `{"lat", "lon"}` (scale like `"5km"`). Values come from the filter columns, never the doc store. Applied in a rescore window: the best `window_size` hits by the query's own score (BM25, fused RRF or vector; default `max(100, max_results)`, at most 10,000; a hybrid request rescores within its fused `rank_window_size` list, a kNN request within its `k` neighbours) are rescored and re-sorted, so block-max WAND keeps pruning on BM25 alone; hits below the window are not returned, `total_hits` still counts every match. Each hit reports `rank_details.base_score`. Missing values use the function's `missing` (default 0, which under `multiply` zeroes the hit). `collapse` / `limit_per` apply to the rescored order; `sort` must be by `_score`; `origin: "now"` responses are not cached. Example — halve the score every 30 days: `"rank_by": {"functions": [{"decay": {"field": "published", "function": "exp", "origin": "now", "scale": "30d", "decay": 0.5}}]}` |
| Geo | `GeoPoint` fields (`"lat,lon"`, `{"lat", "lon"}` or GeoJSON `[lon, lat]`; invalid points are a 400 at index time). **Filters** (work in `filter`, `knn.filter`, `/delete` and `bool`, and prune columnar segments via per-column `geo_bounds` min/max stats): `{"geo_distance": {"distance": "10km", "<field>": <point>}}` (great-circle radius); `{"geo_bounding_box": {"<field>": {"top_left": <point>, "bottom_right": <point>}}}` or `{"top", "left", "bottom", "right"}` (supports antimeridian boxes where `left > right`; `top < bottom` is a 400); `{"geo_polygon": {"<field>": {"points": [...]}}}` or GeoJSON `{"type": "Polygon", "coordinates": [outer_ring]}` (simple outer ring, ≥ 3 vertices; holes and other GeoJSON types are a 400). **Distance sort:** `"sort": [{"_geo_distance": {"<field>": <point>, "order": "asc", "unit": "km"}}]` (units `m`/`km`/`mi`/`ft`/`yd`/`cm`/`mm`/`in`/`nmi`, default `m`; missing docs sort `_last` by default, or `_first`; returns each hit's distance in its `sort` values). A `decay` in `rank_by` with a geo `origin` also blends distance into relevance scores (#212, #944) |
| Highlighting | Any number of text fields per request (including a [nested](#nested-attributes) dotted path such as `author.bio`), Elasticsearch-shaped: `"highlight": {"pre_tags": ["<em>"], "post_tags": ["</em>"], "fields": {"title": {}, "body": {"pre_tags": ["<mark>"], "post_tags": ["</mark>"]}}}`. Each field's tags fall back to the top-level `pre_tags` / `post_tags`, then to `<b>` / `</b>`. Hits return `"highlight": {"title": ["..."], "body": ["..."]}` (one fragment per field value, the whole value with the query's terms marked up); requested fields that a hit lacks or that are not `Text` are left out silently. The legacy single-field form `"highlight": {"field": "body"}` still works and still returns the flat `"highlights": [...]` list; that form and `highlights` are deprecated. Giving both `field` and `fields` is a 400. Fragment size/count options and other highlighter types are not supported (unknown options are ignored) |
| Aggregations | Buckets: `terms`, `composite`, `histogram`, `date_histogram`. Metrics: `cardinality`, `min`, `max`, `sum`, `avg`, `value_count`, `percentiles` (exact up to 4,096 values, then a DDSketch within 1% relative error), top-level or nested under a bucket aggregation via `aggs`. `nested` (`{"nested": {"path": "authors"}, "aggs": {...}}`) runs any aggregations over the elements of an object array, each element counting as one document, and `reverse_nested` (`{}`, no `path`) inside it counts the root documents of a bucket's elements and runs its own `aggs` over them (#717). `filter` (`{"filter": <filter clause>, "aggs": {...}}`) is one bucket of the matching documents. `top_hits` (`size`, `from`, `sort` with `order` / `missing` / `unmapped_type`, `_source`; `from + size` ≤ 100) returns a bucket's best documents with their `_source`, fetched only for the hits the response keeps; inside `nested` a hit is the element. `terms` reports an exact `sum_other_doc_count`. Computed over every document the query and filter match (not just the page), from the filter columns only — see [Aggregations](#aggregations) |
| Total-hit accounting | Capped counting with an `eq` / `gte` relation (`track_total_hits`-style), overridable per query via `exact_total_hits` / `total_hits_cap` |
| Rerank | `"rerank": {"provider": "cohere", "model": "rerank-v3.5", "field": "content", "top_n": 50, "timeout_ms": 2000}` sends the top `top_n` hits (the fused list for a hybrid request) to an external reranker and pages the reordered list. `top_n` defaults to `from + max_results` and must be ≥ it (≤ 1000; ≤ `rank_window_size` when that is set); `timeout_ms` defaults to 2000. Each hit then has `score` = `rerank_score` (the provider's) and `fused_score` (the search-stage score). On timeout or provider error the hits keep search order and the response has `rerank_degraded: true` and `rerank_degraded_reason`; such responses are not cached. Not combinable with `sort` / `search_after`. Providers are configured on the server from the environment (`KOSHA_RERANK_PROVIDERS`, `KOSHA_RERANK_<NAME>_URL` / `_API_KEY` / `_MODEL`; `cohere` reads `COHERE_API_KEY`); any Cohere-style `POST /rerank` API works. Per-provider calls, outcomes, documents, billed units and a latency histogram are under `rerank` in admin `/stats` |
| Degradation signal | `knn_degraded_segments` reports segments whose vector search failed, so a 200 with silently missing neighbors is visible to the caller |

### Weighted multi-query RRF

```json
{
  "namespace": "articles",
  "query_text": "",
  "rank_by": {
    "rrf": {
      "queries": [
        {"query_text": "breach notice"},
        {"query_text": "security incident", "fields": ["title"]},
        {"knn": {"field": "embedding", "vector": [0.1, 0.2], "k": 20}}
      ],
      "k": 60,
      "weights": [2, 1, 0.5],
      "rank_window_size": 100
    }
  },
  "max_results": 10
}
```

Supply 1–16 subqueries, each with one lexical or kNN retriever. The outer
`filter` and each subquery's `filter` are applied together. The contribution
from each list is `weight / (k + rank)`, where rank starts at 1 and `k`
defaults to 60. Omit weights to use 1 for each list; otherwise provide one
finite, nonnegative weight per list with a positive finite sum.

The fixed per-retriever window defaults to 100 (1–1000); kNN also honors
the retriever's own `knn.k`. The fused result set is the deduplicated union
of those lists. `total_hits` counts this union independently of the page
and uses the usual capped `gte` relation unless exact counting is requested.
To page in score-descending, ID-ascending order, use `from` / `max_results`
or pass the last hit's `[score, doc_id]` as strings in `search_after`, keeping
the retrievers, weights, and window unchanged. Cursor paging assumes an
unchanged namespace snapshot. Explicitly sorting by `_id asc` instead
uses a one-value `[doc_id]` cursor, as the Go and TypeScript iterators do
by default. This variant does not use the response cache.

To rerank the fused top `top_n`, add the regular `rerank` object with an
explicit `rerank.query` and page with `from` / `max_results`. The default
`top_n` is fixed at 100, regardless of the page offset. This variant does
not accept top-level retrieval clauses, legacy `rank` / `mode`,
aggregations, highlighting, `collapse`, or `limit_per`. The existing
two-retriever hybrid and `rank_by.functions` score modifiers are unchanged.

### Aggregations

Aggregations go in `aggs`, keyed by a name you choose, in Elasticsearch's
request and response shapes:

```json
{"query_text": "invoice", "max_results": 0,
 "aggs": {
   "avg_amount": {"avg": {"field": "amount"}},
   "latest":     {"max": {"field": "sentAt"}},
   "by_category": {"terms": {"field": "category", "size": 10},
                   "aggs": {"total": {"sum": {"field": "amount"}}}}}}
```

```json
{"aggregations": {
   "avg_amount": {"value": 41.5},
   "latest": {"value": 1718409600000.0, "value_as_string": "2024-06-15T00:00:00.000Z"},
   "by_category": {"buckets": [{"key": "travel", "doc_count": 12, "total": {"value": 498.0}}]}}}
```

- Each aggregation object has exactly one type key. An unknown or misspelled
  type (`stats`, `averag`) is a 400 that lists the supported types.
- For `knn` without a lexical query (with or without a top-level `filter`),
  aggregations and `total_hits` use the same namespace-wide neighbor set (up
  to `knn.k` documents) regardless of page size.
- `min`, `max`, `sum` and `avg` read `Integer` and `Float` fields, and `Date`
  fields as epoch milliseconds (`value_as_string` is added for `min` / `max` /
  `avg` over dates). Date text is parsed as `YYYY-MM-DD[THH:MM[:SS[.fff]]][Z|±HH:MM]`;
  a string value that is neither a date nor a number is skipped. A document
  without the field is skipped, never counted as 0.
- `value_count` counts values in a field of any type. A list value counts once
  per element, as a multi-valued field does in Elasticsearch, so it can exceed
  the number of documents. For a plain count of matching documents use
  `total_hits` (with `exact_total_hits: true` past the cap) or a bucket's
  `doc_count`.
- With no matching values, `min`, `max` and `avg` return `{"value": null}`;
  `sum` and `value_count` return `0`.
- `percentiles` reads the same values as `min` / `max` (see "Percentiles"
  below).
- Sub-aggregations (`aggs` or `aggregations` beside `terms`, `composite`,
  `histogram` or `date_histogram`) may only be metrics (`min`, `max`, `sum`,
  `avg`, `value_count`, `percentiles`); their results
  appear inside each bucket under the sub-aggregation's name. Nesting a bucket
  aggregation, or putting `aggs` under a metric, is a 400.
- Partial results — bucket counts, `(count, sum, min, max)` for metrics, and
  the values or sketch for `percentiles` — are merged across segments before
  anything is finished, so `avg` is the merged sum over the merged count, not
  an average of per-segment averages.
- An aggregation-only request (`max_results: 0`) never reads the document
  store.
- Not supported yet: `stats`, `percentile_ranks`, `range` buckets, `missing` /
  `script` / `format` options.

#### Percentiles

```json
{"query_text": "", "filter": {"match_all": {}}, "max_results": 0,
 "aggs": {
   "latency": {"percentiles": {"field": "tookMs", "percents": [50, 95, 99]}},
   "by_route": {"terms": {"field": "route"},
                "aggs": {"p": {"percentiles": {"field": "tookMs", "percents": [99]}}}}}}
```

```json
{"aggregations": {
   "latency": {"values": {"50.0": 12.0, "95.0": 48.5, "99.0": 130.2}},
   "by_route": {"buckets": [{"key": "/search", "doc_count": 9120,
                             "p": {"values": {"99.0": 141.7}}}]}}}
```

- `percents` defaults to `[1, 5, 25, 50, 75, 95, 99]`; each must be in
  `[0, 100]` and there may be at most 100. `keyed: false` returns
  `"values": [{"key": 50.0, "value": 12.0}, ...]` instead of the object.
- Values are read as for `min` / `max`: `Integer` and `Float` fields, `Date`
  fields as epoch milliseconds (each value then also comes as text, under
  `"50.0_as_string"`, or `value_as_string` with `keyed: false`), and each
  element of a list value. A document without the field is skipped. With no
  values every requested percentile is `null`.
- **Accuracy.** Up to 4,096 values (per aggregation, or per bucket for a
  sub-aggregation) the result is exact: the values are sorted and a
  percentile is interpolated linearly between the two closest ranks, so the
  50th percentile of `10, 20, 30, 40` is `25`. Past that the values go into a
  DDSketch and each reported value is within 1% (relative) of a true value
  at that rank; the 0th and 100th percentiles stay the exact minimum and
  maximum. Elasticsearch uses t-digest, so its estimates on large inputs
  differ slightly from these.
- **Deterministic.** The result depends only on the set of matched values,
  not on how they are split across segments or the order segments are
  merged in, so compaction does not change it.
- A 400 is returned for an empty `percents`, a percentile outside
  `[0, 100]`, and the not-yet-supported `tdigest`, `hdr`, `missing`,
  `script` and `format`.

#### Histograms

```json
{"query_text": "", "max_results": 0, "filter": {"match_all": {}},
 "aggs": {
   "by_size":   {"histogram": {"field": "bytes", "interval": 1024}},
   "over_time": {"date_histogram": {"field": "sentAt", "fixed_interval": "1h"},
                 "aggs": {"total": {"sum": {"field": "amount"}}}}}}
```

```json
{"aggregations": {
   "by_size": {"buckets": [{"key": 0.0, "doc_count": 3}, {"key": 1024.0, "doc_count": 0},
                           {"key": 2048.0, "doc_count": 1}]},
   "over_time": {"buckets": [{"key": 1718409600000, "key_as_string": "2024-06-15T00:00:00.000Z",
                              "doc_count": 2, "total": {"value": 41.5}}]}}}
```

- A value `v` lands in the bucket keyed
  `floor((v - offset) / interval) * interval + offset`, so a value exactly on
  a boundary starts the higher bucket and negative values round down
  (`-0.5` with `interval: 10` is in bucket `-10`). `histogram` computes this
  in floating point (as Elasticsearch does); `date_histogram` in integer
  epoch milliseconds, in UTC unless `time_zone` is set.
- `histogram` takes `field`, `interval` (a number > 0), optional `offset`
  (a number), `min_doc_count`, `extended_bounds` and `hard_bounds`. It reads
  `Integer` and `Float` fields, and string values that are numbers or dates
  (as epoch milliseconds).
- `date_histogram` takes `field` and either `fixed_interval` — a positive
  whole number and one of `ms`, `s`, `m`, `h`, `d` (`"30s"`, `"5m"`, `"1h"`,
  `"7d"`) — or `calendar_interval`, a single unit: `1m`, `1h`, `1d`, `1w`,
  `1M`, `1q`, `1y` (`minute`, `hour`, `day`, `week`, `month`, `quarter`,
  `year`; weeks start on Monday, as in Elasticsearch). Multiples such as
  `2M` are a 400, as in Elasticsearch — use `fixed_interval` for fixed-length
  multiples. Month, quarter and year buckets start on the first day of the
  civil month / quarter / year (leap years included), so they are 28 to 31,
  90 to 92, or 365 / 366 days long. `offset` is a signed duration (`"+6h"`,
  `"-30m"`) or milliseconds. `Date` fields are read as epoch milliseconds;
  `Integer` fields are taken to already be epoch milliseconds.
- **`time_zone`** (`date_histogram`): an IANA name (`"Europe/Paris"`,
  `"America/New_York"`), a UTC offset (`"+05:30"`, `"-08:00"`, `"+0530"`), or
  `"UTC"` / `"Z"`. The tz database is compiled into the binary, so containers
  without `/usr/share/zoneinfo` work. As in Elasticsearch, buckets are
  rounded on the zone's wall clock: a `1d` bucket runs from local midnight to
  local midnight, so across a daylight-saving change it is 23 or 25 hours
  long, and `1M` / `1q` / `1y` follow the local calendar. For `1m` / `1h`
  calendar intervals and any `fixed_interval`, a bucket starts at the latest
  instant whose wall-clock time is a multiple of the interval: across a
  fall-back the repeated hour is two buckets (`01:00-04:00` then
  `01:00-05:00` in New York), and across a spring-forward the skipped hour
  has no bucket. `offset` is applied in UTC around the zone rounding, as in
  Elasticsearch (`"time_zone": "Europe/Paris", "offset": "+6h"` gives days
  starting 06:00 Paris time). `key` is the UTC epoch milliseconds of the
  bucket start; `key_as_string` is that instant on the zone's clock with its
  offset (`2024-03-10T00:00:00.000-05:00`). Without `time_zone` (or with a
  zero offset) it ends in `Z` exactly as before.
- **`extended_bounds`** `{"min", "max"}` (either may be left out) widens the
  gap-filled range to the buckets holding `min` and `max`, so a chart of a
  fixed window gets leading and trailing zero buckets — with
  `min_doc_count: 0` only. **`hard_bounds`** `{"min", "max"}` keeps only
  buckets whose key lies in `[min, max]`, as in Elasticsearch: a value whose
  bucket key is outside is dropped (so with `interval: 5` and `max: 20` the
  value 20.5 still counts in bucket 20, and a `min` in the middle of a bucket
  drops that whole bucket), and gap filling stops at the bounds. Gap filling
  goes by key, so across a fall-back night sub-hour buckets are filled in
  time order. For `date_histogram` the bounds are date
  strings (one without its own offset is wall-clock time in `time_zone`) or
  epoch milliseconds.
- Anything else is a 400 with the reason: a malformed interval
  (`"1 banana"`, `"1.5h"`, `"1w"` as a fixed interval), a zero or negative
  interval, both or neither of `fixed_interval` / `calendar_interval`, a
  calendar multiple (`"2M"`), the deprecated `interval` on `date_histogram`,
  an unknown `time_zone`, bounds with `min` greater than `max` or a bound
  that is not a date, `time_zone` on `histogram`, and the not-yet-supported
  `keyed`, `order`, `missing` and `format`.
- Buckets are sorted by key ascending. `key` is a number; `date_histogram`
  also returns `key_as_string` (RFC 3339, millisecond precision).
- **Empty buckets.** `min_doc_count` defaults to 0, as in Elasticsearch:
  every bucket between the lowest and the highest non-empty bucket (widened
  by `extended_bounds`, clipped by `hard_bounds`) is returned, empty ones
  with `doc_count: 0` (and their metric sub-aggregations `null`, or `0` for
  `sum` / `value_count`), so a time series has no missing days; calendar
  buckets are filled month by month (quarter, year, local day). With
  `min_doc_count: n ≥ 1` only buckets holding at least `n` documents are
  returned. A histogram that would return more than 10,000 buckets, filled
  gaps and extended bounds included, is a 400 — use a larger interval, a
  narrower query or `extended_bounds`, or `min_doc_count: 1`.
- A document counts once per bucket: a multi-valued field with two values in
  one bucket adds 1 to it, with values in two buckets adds 1 to each.
- Each segment buckets its own matches with the request's interval and
  offset, and the coordinator sums counts bucket by bucket, so results are
  the same however the documents are split into segments.

### Nested attributes

A `Keyword` field whose value is the JSON text of an object, or of an array
of objects, is a nested container. Filters, `sort`, aggregations and
`highlight` address its leaves by dotted path (`author.name`), and a hit
returns the field exactly as it was sent. The Python client sends a `dict`
this way automatically.

```json
{"id": "1", "fields": [
  {"name": "author",  "field_type": "Keyword", "value": "{\"name\":\"Ada\",\"org\":\"acme\",\"age\":36}"},
  {"name": "authors", "field_type": "Keyword", "value": "[{\"name\":\"Ada\",\"org\":\"acme\"},{\"name\":\"Bob\",\"org\":\"beta\"}]"},
  {"name": "tags",    "field_type": "Keyword", "value": "[\"a\",\"b\"]"}]}
```

```json
{"query_text": "", "filter": {"bool": {"must": [
   {"term": {"author.org": "acme"}}, {"range": {"author.age": {"gte": "30"}}}]}},
 "sort": [{"author.age": {"order": "desc"}}],
 "aggs": {"by_author": {"terms": {"field": "authors.name"}}}}
```

**Semantics are flattened, like Elasticsearch's `object` type, not
`nested`.** Each dotted path collects the leaves of every element of an
array, and the link between leaves of the same element is lost. With the
`authors` value above:

| Filter | Matches? | Why |
| --- | --- | --- |
| `authors.name = Ada` | yes | `authors.name` is `[Ada, Bob]` |
| `authors.name = Ada AND authors.org = acme` | yes | Ada is at acme |
| `authors.name = Ada AND authors.org = beta` | **yes** | `authors.org` is `[acme, beta]`; no author is both Ada and at beta, but the paths are matched independently |
| `authors.name = Cy` | no | no element has that name |

For "same element" matching, wrap the filter in a `nested` clause (#717):
it matches a document when one element of the objects at `path` passes the
whole inner filter on its own, as OpenSearch's `nested` query does.

```json
{"nested": {"path": "authors", "query": {"bool": {"must": [
   {"term": {"authors.name": "Ada"}}, {"term": {"authors.org": "beta"}}]}}}}
```

does not match the `authors` value above. `path` may lead through objects
and arrays (`case.parties`), and a `nested` clause may hold another one for
a deeper path. The inner filter can use the columnar clauses (`term`,
`terms`, `range`, `exists`, `prefix`, `glob`, `regex`, `bool`, `match_all`, and
`nested`); `contains_tokens`, `contains_token_sequence`, `spans` and `ids`
inside it are a 400, since text is not indexed per element. The clause is
evaluated from each container's stored JSON and is cached per segment, but
bloom filters cannot skip segments for it.

- Each leaf is indexed under its full path. Objects inside arrays, and arrays
  inside arrays, are flattened into the same path. `null`, `{}` and `[]` do
  not add a value.
- A path with several values is multi-valued. A filter matches if any value
  matches. A `terms` bucket counts a document once per distinct value, so a
  value repeated in one document still counts once. Metric aggregations
  (`sum`, `avg`, `value_count`...) see every value.
- Numbers go to the numeric (float) column, with one entry per value, so
  `range`, numeric `sort` and metrics work on them. Strings and booleans go to
  the keyword column. If several values are stored at one path, they are kept
  as their JSON-list text, the same convention `tags` above uses. If a path
  has both strings and numbers in one document, all of its values are stored
  as strings, so keep each path to one JSON type.
- Leaves are filter and sort values. They are not tokenized for full-text
  `query_text` search.
- Dotted paths are worked out each time a segment is built. A container
  indexed before this release can be addressed by dotted path once its
  segment is rebuilt by compaction or re-indexing. Flat documents are
  unaffected.
- The field names a query uses can be listed with
  `SearchQuery::field_paths()`. `validate_field_paths()` rejects a path that
  a namespace schema does not know. Until namespace schemas are enforced on
  search, unknown paths are allowed and match nothing.

### Indexing and writes

- Per-field inverted indexes (#249): besides the combined index of every `Text` field, each segment indexes each `Text` field on its own — postings, per-document lengths and statistics — for `fields` queries and field-restricted phrases. See [Per-field indexes](#per-field-indexes).

- Bulk document indexing, with field types `Text`, `Keyword`, `Integer`, `Float`, `Date`, `Boolean`, `Vector`, `GeoPoint`.
- `Text` values longer than 256 chars (`KOSHA_TEXT_FILTER_IGNORE_ABOVE`; `off` disables the cap) are full-text searchable and returned in hits, but are not copied into the filter columns, so `term`/`terms`/`range` filters, `sort`, and aggregations do not see them. This matches Elasticsearch's dynamic-mapping `keyword` `ignore_above: 256`. Use `Keyword` for a long value that must be exact-matched.
- Vector field values are stored once, as binary f32, in each segment's `doc_vectors.bin` instead of as JSON text in `doc_store.bin` (`KOSHA_VECTOR_STORE=sidecar`, the default). Hits and compaction still see the full vector, which comes back as the f32 values that were indexed, re-serialized as JSON. Its text can differ from what was sent: digits beyond f32 precision are lost, and so is number formatting. Set `KOSHA_VECTOR_STORE=inline` to keep the old layout. **Before rolling back to a release older than this change, set `inline` and compact:** older binaries can't read the sidecar, and an older binary compacting a sidecar segment drops its vectors.
- Each `Vector` field gets its own ANN index per segment (#204). A segment with one vector field is byte-identical to before. **A release older than this change reads only a segment's first vector column, for any `knn.field`, and fails to compact a segment whose columns differ in dimension:** don't roll back past it once documents with several vector fields have been flushed.
- i8 vector quantization (#210) is a writer setting: flushes and compactions written while it is on produce i8 indexes, and existing segments keep theirs until compaction rewrites them (from the f32 vectors in `doc_vectors.bin` or the doc store, never from the i8 copy). **Turn it on only after every query pod runs a release that reads i8 indexes**, since an older reader cannot read them and fails the kNN, and **turn it off and compact before rolling back** past that release. With it off, segments are byte-identical to before. Rescoring reads `doc_vectors.bin` where it is local; a segment stored with `KOSHA_VECTOR_STORE=inline`, or whose sidecar is not yet hydrated from S3, returns the i8 estimates (within ~0.01 of the exact cosine).
- Upsert by document id — segments holding a prior version of an id are rewritten.
- Delete by query (tombstone-based) and a document `exists` check.
- Write-ahead log for buffered documents, replayed on restart.
- Auto-flush at a configurable document threshold (`KOSHA_FLUSH_THRESHOLD`), plus an explicit `flush` that indexes writes immediately. A buffer that stays below the threshold is flushed and published once it has been pending for `KOSHA_FLUSH_MAX_AGE_MS` (default 1000; `0` disables), similar to Elasticsearch's `refresh_interval`. The Python client flushes only on `refresh=True` / `"wait_for"` or `indices.refresh()`, not after every bulk batch.
- Read-your-writes without a flush (#255): searches default to `"consistency": "strong"` (body field, or `consistency=` on `GET /search`), which also scans the namespace's acknowledged-but-unindexed writes exhaustively — on a query pod by reading them from the ingest pod over `GET /internal/namespaces/{ns}/unindexed` (needs `KOSHA_INTERNAL_API_KEY` on both; without it a query pod defaults to `eventual` and refuses an explicit `strong` with 503). Upserts show only the newest version and deletes apply immediately; `exhaustive_search_count` in the response is how many unindexed documents were scanned. While the ingest pod has flushed but not yet published a new manifest (an upload in flight, or publication failing), a strong search on a query pod is answered from the last published manifest instead of failing, and the response carries `consistency_fallback` saying why; otherwise the field is absent. `"eventual"` searches indexed segments only. `KOSHA_DEFAULT_CONSISTENCY` sets the default. The unindexed backlog per namespace is capped by `KOSHA_MAX_UNINDEXED_BYTES` (default 2 GiB, `0` disables) and `KOSHA_MAX_UNINDEXED_DOCS` (unset by default): past either, `/index` and `/replace` return 429 with `retry-after: 1`. The ingest pod's `GET /v1/stats` reports `unindexed_documents` / `unindexed_bytes` per namespace.
- Size-tiered compaction with a cap on merged-segment size (5 GiB default). A background scheduler (on the `indexer` pod, or on the write pod unless `KOSHA_COMPACTION_ON_INGEST=false`) runs a tiered pass on any namespace past the segment trigger every `KOSHA_COMPACTION_INTERVAL_MS` (default 30000; `0` disables), at most `KOSHA_COMPACTION_MAX_CONCURRENT` passes at a time (default 1). Every pass plans its merge group from S3 object sizes before downloading anything, hydrates only that group, and evicts the superseded inputs from local disk once the merge is published, so a pass needs about 2 x the cap of local disk rather than the whole namespace. A `full` pass loops capped groups inside one job until none fits; job results report `groups`, `bytes_hydrated`, `bytes_evicted` and `peak_local_bytes`. `POST /v1/admin/compact-namespace` also accepts `"async": true` and returns `202` with a job id; poll `GET /v1/admin/compaction-jobs/{id}`, or see scheduler state in `GET /v1/admin/compaction-status`. Building a segment (flush or merge) keeps at most `KOSHA_SEGMENT_BUILD_MEMORY_BYTES` (default 256 MiB) of postings in memory: stored documents stream to disk as they're added, and postings over the budget spill to sorted runs that are merged on disk when the segment is finished. That final merge streams each term's postings through the encoder, so a term that appears in every document doesn't need its posting list in memory, and compaction passes vectors through as f32. A merge's peak heap is about the budget plus ~35 B per merged document (doc-store offsets and field lengths) plus the vocabulary, not counting short filter values and vectors (#253).
- Segment garbage collection. Every publish records the segments and deletion generations it stops referencing in the manifest (`retired`). Each pod removes its local copies once `KOSHA_LOCAL_GC_GRACE` (default 5m) has passed and no in-flight search can still read them, checked every `KOSHA_LOCAL_GC_INTERVAL_MS` (default 60000; `0` disables). `POST /v1/admin/gc` `{"namespace"?, "dry_run": true}` lists (dry run, the default) or deletes the S3 objects no current manifest references: retired ones after `KOSHA_GC_GRACE` (default 1h), never-recorded orphans after `KOSHA_GC_ORPHAN_GRACE` (default 24h). A segment's `_COMMIT` is deleted before its data. Counters (`kosha_gc_bytes_reclaimed_total`, `kosha_gc_segments_deleted_total`, `kosha_retired_segments`, local equivalents) are under `gc` in `GET /v1/stats`. `k8s/base/cronjob-segment-gc.yaml` runs it daily, shipped suspended and in dry-run mode.

### Storage and caching

- S3 as the source of truth; any S3-compatible endpoint works (MinIO locally, path-style supported).
- Local NVMe read-through cache, size-bounded with LRU eviction.
- Lazy segment loading — the doc store, filter columns, and postings are read on demand. A cold query fetches only its result page's documents from S3: ranged GETs for those documents' byte spans in `doc_store.bin` (and `doc_vectors.bin`), with nearby spans coalesced into one GET (`KOSHA_DOC_SPAN_COALESCE_GAP_BYTES`, default 64 KiB). Fetched spans are kept in a per-segment sparse span cache that counts toward the cache budget, so a warm repeat makes no S3 request. A segment that has served `KOSHA_DOC_SPAN_PROMOTE_GETS` ranged GETs (default 64) or `KOSHA_DOC_SPAN_PROMOTE_BYTES` (default 16 MiB) is hydrated whole in the background and its spans are dropped. `KOSHA_DOC_STORE_READ_MODE=whole` restores whole-file fetches per page segment. The `search timing:` log line reports `page_gets`, `page_ranged_kb`, `page_whole_files` and `page_whole_mb`; `GET /stats` reports the totals under `doc_store_reads`. Postings are read the same way (#245): segments are written with raw (uncompressed) posting shards (`KOSHA_POSTINGS_RAW_BLOBS`, default `1`; the footer records `posting_blobs_raw`), so a cold query fetches only its terms' postings spans, positions included, in one batch of ranged GETs. A shard that has served `KOSHA_POSTING_SPAN_PROMOTE_GETS` ranged GETs (default 32) or `KOSHA_POSTING_SPAN_PROMOTE_BYTES` (default 8 MiB) is hydrated whole. kNN queries fetch only `vector.offsets` up front and then the probed postings of `vector.idx` by range. Older or compressed-shard segments, wildcard queries, and `KOSHA_POSTINGS_READ_MODE=whole` keep whole-file fetches. A cold BM25 query is 3 sequential S3 round trips (scaffolding: footers, `inverted.idx`, `doc_store.offsets`; postings; page documents), or 4 when the node must first fetch footers it has not cached (persisted manifests no longer carry them, #241). The `search timing:` line adds `s3_rounds`, `s3_bytes`, `postings_gets`, `postings_ranged_kb`, `postings_whole_files`, `postings_whole_mb`, `vector_gets`, `vector_ranged_kb` and `vector_whole_files`; `GET /stats` reports `posting_reads`. Raw shards cost some disk and S3 space: about 25% more for the shard files on a synthetic corpus, since postings are already varint/delta coded.
- A segment whose `doc_store.offsets` sidecar is missing from S3, or fails the reader's sanity check, is still searchable: the query pod fetches that segment's `doc_store.bin` instead, logs a WARN naming the segment, and counts it in `doc_store_offsets_fallbacks` on `GET /v1/stats`. Repair such segments with `POST /v1/admin/backfill-offset-tables` so cold queries stop paying for the full doc store.
- For legacy split-chunks mirrors, `POST /v1/admin/backfill-offset-tables` with `{"namespace":"tenant/ns","mode":"prune_i8_placeholder_vectors","wait":true,"concurrency":1}` rewrites the clustered i8 column named `vector`. Run this only where `__hasVector=false` identifies absent embeddings. Each removal requires a pure first-basis-vector cluster, a matching i8 entry and an unambiguous false marker. Missing or conflicting markers preserve the row, even with `force`. This operation reads every posting in affected segments in sequential windows, writes survivors to a new slot and records excluded row IDs in the footer for exact searches and compaction. Upgrade all readers and compactors before pruning. Old binaries ignore these exclusions and can return or reindex removed placeholders. Inspect `failed`, `converted` and `published_shards` before continuing. The original `prune_placeholder_vectors` mode remains f32-only.
- In-memory parsed-segment cache governed by a live-bytes ledger and an admission gate, with a per-request hydration byte budget and bounded hydration concurrency.
- Posting-blob presence cache, postings cache, and vector-postings cache.
- Whole-response result cache for `POST /search` (bypassable per query with `no_cache`).
- Cross-replica hydration leases in Postgres: one pod fetches a cold segment from S3, its peers stream the bytes from it over `GET /internal/segment/...` rather than stampeding S3.
- Bloom filters over terms and filter fields, so a segment that cannot match is skipped without being read.
- Columnar filter index (#244, `KOSHA_FILTERS_WRITE_VERSION=2`; default `1` keeps the row-oriented `filters.bin`): one file per filter column plus a small `filters.toc`, with dictionary + roaring-bitmap string columns, zone-mapped numeric columns, and per-column stats in the footer. A query node fetches only the TOC and the columns the query's filter, sort, collapse and aggregations name — about 3.6% of the filter bytes for a one-field filter in the `filtered_broad_query` bench. Columnar segments evaluate filters from term bitmaps, zone maps and presence bitmaps, and aggregate and sort from the column arrays: `term`/`terms`/`range` filters are 40x+ faster on a 1M-document segment (`filter_eval_1m` bench). A `range` filter skips every columnar segment whose per-column min/max cannot overlap it without hydrating it (#702): a "last 15 minutes" query on time-ordered logs reads only the segments holding those minutes. The skipped count is `timings.segments_pruned_by_range` (and `segments_pruned_by_range=` on the `search timing:` line), and delete-by-query skips columnar segments whose column stats rule its filter out without opening them (it never prunes on blooms). Readers handle both formats; see DESIGN.md §6.2 for the rollout and rollback rules.
- Explicit roles and single-writer fencing (#254). `KOSHA_ROLE` is `query`, `ingest`, `indexer` or `standalone`, validated at startup (unset keeps the old inference from `KOSHA_INGEST_HOST`; `compaction` is refused in favour of `indexer`). Writer pods take a per-namespace writer lease in the control store (`kosha.writer_leases`, migration 003), renew it every TTL/3 (`KOSHA_WRITER_LEASE_TTL_MS`, default 30000) and present its fencing token on every manifest CAS. A second writer is refused with 503 + `Retry-After`; a writer whose lease was taken over stops accepting writes for the namespace and drops its unpublished state instead of rebasing. `KOSHA_WRITER_LEASE=off` restores plain CAS. The `indexer` role runs compaction off the ingest pod (`KOSHA_COMPACTION_ON_INGEST=false` there) and serves only probes and the compaction admin API. Rollout: binaries from before #254 do not check fencing, so keep ingest at `replicas: 1` with `Recreate` and roll every writer to a fencing build.
- Namespace warmup on boot, gated behind `/readyz` so traffic is not routed to a cold pod. Warming is usage-driven (#213): pods count reads per namespace, segment and file class, persist the hot set to `_warmset/<role>.json` in S3, and warm it at the next boot alongside the explicit `KOSHA_WARMUP_NAMESPACES`. Query pods poll the manifest version of hot namespaces (`KOSHA_REWARM_INTERVAL_MS`, default 5000) and fetch the segments a flush or compaction adds before the next query. `KOSHA_WARMUP_BUDGET_BYTES` caps what warming keeps local (hottest first); `GET /v1/admin/warmup-status` reports what was warmed and skipped. `KOSHA_WARMUP_USAGE=0` turns the usage-driven part off. `POST /v1/namespaces/{ns}/hint_cache_warm` (turbopuffer's `hint_cache_warm`, #770) warms one namespace in the background on the pod that receives it, before its first query; repeats within `KOSHA_WARM_HINT_TTL_SECS` (default 60) are no-ops, at most two passes run per pod (`busy` beyond that), an unknown namespace is a 404, and the pass shows in `warmup-status`.

### Control plane and operations

- Namespace registry and manifest store, in-memory by default or Postgres-backed (`postgres` feature + `DATABASE_URL`), with compare-and-swap manifest publishes.
- Multi-tenancy: every API key maps to a tenant prefix that scopes all namespace access.
- Read/write split: query pods forward every mutating route to `KOSHA_INGEST_HOST` and serve reads locally. A background refresher on each query pod polls every namespace's manifest version in one control-store query every `KOSHA_MANIFEST_REFRESH_MS` (default 500; `0` disables it and the pod checks before every search instead) and swaps in manifests that advanced; searches already running finish on the snapshot they started with, and namespaces in `KOSHA_WARMUP_NAMESPACES` have the new version's scoring set fetched before the swap. Searches don't touch the control store unless they pass `max_staleness_seconds` (body field or query parameter) and the namespace was last confirmed current longer ago than that. If the control store is unreachable, query pods keep serving their last-known-good manifests and only a namespace the pod never loaded fails (503). `GET /v1/stats` on a query pod reports per-namespace `manifest_version`, `stored_manifest_version`, `last_refresh_at` (Unix seconds) and `manifest_lag_seconds`, plus a `manifest_refresh` block with error counters and the maximum lag.
- Namespace sharding with a fixed shard count set at creation (`POST /v1/namespaces/{ns}/shards`): documents route by id to N shard namespaces, each with its own manifest, segments, flushes and compaction; searches read all shards as one namespace. See [Namespace sharding](#namespace-sharding).
- Backpressure controls: max concurrent searches, search queue depth and timeout, hydration concurrency, admission timeout.
- `GET /healthz` (liveness), `GET /readyz` (readiness), `GET /v1/stats` and per-namespace stats.
- `GET /metrics` in Prometheus text format: search outcomes and latency histograms, queue depth, cache bytes, hydrations and lease outcomes, degraded kNN segments. Unauthenticated by default (`KOSHA_METRICS_AUTH=admin` to require the admin key, `KOSHA_METRICS=off` to disable). See [docs/metrics.md](../metrics.md).
- A built-in read-only dashboard at `/dashboard` (#214), off by default (`KOSHA_DASHBOARD=on`): the tenant's namespaces, per-namespace detail with a recent-latency sparkline, the tenant's metered usage, and a query console that shows hits, scores and the timing breakdown and flags `knn_degraded_segments` in red. It calls the normal API with the key pasted into the page. See [docs/dashboard.md](../dashboard.md).
- A self-service console (#345), off by default (`KOSHA_CONSOLE=enabled`): sign-up with email verification (`KOSHA_SIGNUP=enabled`), password login and reset, Google and GitHub sign-in, per-organization OIDC single sign-on, and a web UI at `/console` for organizations, members and invites, projects, tenants, API keys (shown once), namespaces with document counts and sizes, usage, plan, the audit log and SSO settings. Sessions are cookies that authenticate the console only; the data plane keeps using API keys. SAML is not supported yet. See [docs/organizations.md](../organizations.md#self-service-console).
- Admin endpoints: create API key, rebuild filter blooms, backfill offset tables, compact a namespace (sync or async), compaction job and scheduler status, warmup status, import a namespace.
- Schema migrations via `kosha-server migrate`.
- Usage metering per tenant and namespace (#348), off by default (`KOSHA_USAGE_METERING=on`): searches, bytes returned and fetched, bytes, documents and vector dimensions written, and an hourly snapshot of stored bytes and stored vector dimensions, as idempotent raw events in `kosha.usage_events` (migration 005), read back with `GET /v1/usage` and on the dashboard's Usage page. See "Usage metering" in [docs/configuration.md](../configuration.md).
- Usage reconciliation (#348): `GET /v1/admin/usage/reconcile` and the one-shot `kosha-server reconcile-usage` compare each namespace's stored-bytes snapshot with the objects under its storage prefix (listings only), separate what the manifest references from retired, untracked and stray objects, and flag storage without snapshots and snapshots without storage, deleted namespaces included. The command prints JSON and exits non-zero when a namespace is out of tolerance; `k8s/base/cronjob-usage-reconcile.yaml` runs it daily, shipped suspended. See "Reconciling stored bytes with object storage" in [docs/configuration.md](../configuration.md).
- Billing (#349), off by default (`KOSHA_BILLING=on`): free, usage-based and enterprise plans from a JSON catalog, a monthly job that rates usage into invoices (`kosha.billing_accounts`, `kosha.billing_invoices`, migration 007), free-tier limits and non-payment restrictions (read-only, then suspended) enforced with `402`, and an optional Stripe provider. See "Billing" in [docs/configuration.md](../configuration.md).
  Second part: signed Stripe webhooks (idempotent, polling `sync` kept as fallback), self-service
  checkout and customer portal (`POST /v1/billing/checkout`, `POST /v1/billing/portal`, `admin`
  scope), dunning retries and notices (log or HTTP webhook), an opt-in in-process scheduler for
  close-period, sync and dunning (`KOSHA_BILLING_SCHEDULER=on`, one pod at a time), proration of
  plan changes inside a month, and plan catalog hot reload. USD only, no tax. See "Billing" in
  `docs/configuration.md`.
- Namespace branching (copy-on-write). `POST /v1/namespaces/{ns}/branch` with `{"name": "<branch>"}` creates a new namespace whose manifest lists the parent's segments and deletion bitmaps where they already are, so it takes the same time for 1M documents as for 10 and copies nothing. Writes, deletes, upserts and compactions on the branch go to the branch's own prefix; the parent's files and query results do not change. `GET /v1/namespaces/{ns}/branches` lists a namespace's branches (`GET .../stats` on a branch shows its parent and how many segments it still shares). `DELETE /v1/namespaces/{ns}/branch` deletes a branch and removes only the objects in its own prefix that no remaining manifest lists: segments a branch of the branch still uses are kept. Only branches can be deleted this way. Admin rewrites (`rebuild-filter-blooms`, `backfill-offset-tables`) on a branch skip the segments it shares with its parent. Segment GC never deletes an object a branch still lists, and `DELETE /v1/namespaces/{ns}` refuses (409) a namespace whose segments a branch still shares: delete the branches first. A sharded namespace cannot be branched yet.

### API and clients

- HTTP/JSON `/v1` API (see [HTTP routes](http-api.md#http-routes)), published as a generated OpenAPI 3 document (`api/openapi/v1/kosha.openapi.json`) with one error model (`docs/api/errors.md`). The Phase 1 unversioned routes are deprecated (`Deprecation`/`Sunset` headers) and can be turned off per pod or tenant; see [docs/api/versioning.md](../api/versioning.md).
- `proto/kosha/v1/*.proto` describes the wire format and generates the OpenAPI documents (`make openapi`).
- `kosha` CLI (built from `crates/kosha-cli`, not yet on crates.io): health, index, search, flush, delete, stats, admin commands, named profiles, `--json` output, and a `kosha curl` escape hatch.
- OpenSearch-compatible Python client, [`kosha-client` on PyPI](https://pypi.org/project/kosha-client/): `search`, `index`, `bulk`, `count`, `update`, `delete_by_query`, `update_by_query`, `scroll`, plus `indices` and `tasks` namespaces, translating the ES query DSL to Kosha's native shape. What it supports, partially supports and rejects: [docs/compat/opensearch.md](../compat/opensearch.md). Moving an index over: [docs/migration/from-elasticsearch.md](../migration/from-elasticsearch.md).
- TypeScript ([clients/typescript](../../clients/typescript)) and Go ([clients/go](../../clients/go)) SDKs for the native `/v1` API, typed from the OpenAPI document: namespaces, schema, upsert/merge, search, a `search_after` iterator, batched bulk indexing, and retries on `429`/`503` that honour `Retry-After`. All three SDKs share one retry policy ([clients/conformance/RETRY.md](../../clients/conformance/RETRY.md)) and one conformance suite run against a live stack in CI ([clients/conformance](../../clients/conformance)). The TS and Go SDKs take native bodies only (no OpenSearch DSL translation).

### Not supported yet

- Reranking over more than one field, and ES `text_similarity_reranker` retrievers in the Python client.
- Multi-field scoring other than a boosted sum (`dis_max` / `best_fields` tie-breakers, turbopuffer `Product` / `Max` of fields), field-name patterns in `fields`, and block-max WAND for `fields` queries.
- Analyzer features beyond the list in [Analyzers](#analyzers): infix n-grams (index-time `edge_ngram` is supported), CJK dictionary segmentation (`standard@2` splits Han ideographs one per token), full Unicode case folding (`ß` and `SS` stay distinct). Other `FieldSchema` members (`type`, `stored`) are stored but not enforced — field types still come with each document, and changing them is always online ([Schema evolution](schema.md#schema-evolution)). `indexed: false` is enforced; see the store-only row above.
- Fuzzy: block-max WAND over expansions (fuzzy queries score every posting of every expansion), highlighting of fuzzy matches, fuzzy inside `fields` / `match_phrase`, bloom pruning for two-edit tokens.
- Native embedding model changes do not reindex automatically, late-interaction bags are not embedded, and the original text of an embedded field is not kept.
- gRPC — the service is defined in the proto, but HTTP/JSON is the only implemented transport.
- A namespace-level centroid index shared across segments and updated from the WAL (#253 step 2): each segment still carries its own postings, and a kNN probes every segment's centroids under the global budget.

## Per-field indexes

Every segment has always held one **combined** inverted index: all `Text` fields of a document
tokenized together, with one length per document. It is unchanged and still answers every query
without `fields`, so default ranking is exactly what it was. Segments written since #249 add, in
the same `inverted.idx` and posting blobs:

- each field's own postings (key `\0{field}\0{term}`; no analyzer emits a NUL, so field keys
  never collide with combined terms) and a norms list holding each document's length in the field;
- `field_index` in `footer.json`: per-field `doc_count` / `total_length`, and the position gap.

Positions of consecutive `Text` values in a document are now 65,536 apart in both indexes, and
the phrase slop is clamped below the gap, so a phrase cannot match across fields.

**Existing namespaces keep working without reindexing.** A segment written before this change has
no `field_index`. A `fields` query or a field-restricted phrase is answered there from its combined
index (it matches the terms in any field, boosts ignored) — never with zero hits — and phrases
there can still span fields as before. Compaction rewrites such segments with per-field indexes.
Until then a namespace with both kinds scores them with different statistics.

**Cost.** On a two-field corpus (`title` ~6 words, `content` ~60) per-field indexes make the
inverted index 2.3x larger on disk and segment builds 1.5x slower (`cargo bench -p kosha-query
--bench field_bm25`). An open segment's term dictionary holds the field keys too: on the
one-field `segment_memory` corpus resident memory while open goes from 6.9 to 13.1 MiB and a cold
broad query from ~2 to ~5.6 ms (`cargo bench -p kosha-query --bench segment_memory`, with and
without `KOSHA_FIELD_INDEX=off`); warm queries are unchanged. `KOSHA_FIELD_INDEX=off` writes segments exactly as before (no field
postings, no position gap). **Before rolling back** to a binary older than this change, set it and
compact: an older binary ignores `field_index` but lists field keys among a segment's terms, so a
leading-`*` wildcard could match them.

## Fuzzy bloom

A fuzzy token can't be looked up in a segment's term bloom: its expansions are only known from the
dictionary. Testing every string within one edit would take hundreds of probes, and a 1%
false-positive bloom says "maybe" to at least one of them nearly every time. Segments written
since #201 therefore add `fuzzy_bloom` to `footer.json`: a bloom over every combined-index term and
every string one character deletion away from it. Two strings are within one edit only if these
neighbourhoods meet, so a one-edit token needs `len + 1` probes, and a segment that rejects all of
them for a required token is skipped without being fetched or opened. Zero-edit tokens are tested
against the ordinary term bloom; two-edit tokens are never pruned.

The neighbourhood is ~8x the vocabulary, so the bloom is only written for segments with at most
32,768 neighbourhood strings (about 4,000 terms, ≤ ~40 KB of footer); larger segments, and every
segment written before #201, have none and are always searched. `POST /v1/admin/rebuild-filter-blooms`
also writes it for existing small segments. Older binaries ignore the key.

## Analyzers

A namespace schema chooses how each `Text` field is analyzed (issues #220, #221). Set it with
`POST /v1/namespaces/{ns}/schema` (read it back with `GET`); the body is a proto `NamespaceSchema`:

```json
{"fields": {
   "title": {"analyzer": ["standard@2", "stop", "stem"]},
   "sku":   {"analyzer": ["keyword"]},
   "body":  {"analyzer": ["standard", "stop"], "stopwords": ["the", "a"]}},
 "default_analyzer": ["standard@2"]}
```

The first name picks the analyzer, every later name appends a filter:

| Analyzer | Tokens |
| --- | --- |
| `standard` (default) | Legacy tokenizer: split on whitespace, trim ASCII punctuation from each word's edges, lowercase. `hello,world` is one token |
| `standard@2` | Unicode: UAX #29 word boundaries (`unicode-segmentation`), also split at `.`/`:` between letters, lowercase. `hello,world` → `hello` `world`; `naïve.café` → `naïve` `café`; `3.14` stays whole; Han ideographs are one token each |
| `keyword` | The whole value, untouched — one token, case-sensitive |
| `lowercase` | The whole value, lowercased — one token |
| `whitespace` | Split on whitespace; case and punctuation kept |
| `arabic`, `danish`, `dutch`, `english`, `finnish`, `french`, `german`, `greek`, `hungarian`, `italian`, `norwegian`, `portuguese`, `romanian`, `russian`, `sinhala`, `spanish`, `swedish`, `tamil`, `turkish` | Language analyzer (19 languages, #804, #946): `standard@2`, `lowercase`, `stop_<language>`, and `stem_<language>`, like Elasticsearch's language analyzers. The field's `stopwords` replace the built-in list |
| `path_hierarchy` | Every `/`-prefix of the value, case kept: `/a/b/c` → `/a` `/a/b` `/a/b/c`. For folder filters: `contains_tokens` on `/a/b` matches everything under it |
| `cjk` | Dictionary-free CJK bigram tokenizer (#814): each run of Han, Hiragana, Katakana or Hangul becomes overlapping bigrams (`東京都` to `東京`, `京都`; a lone character stays a unigram), like Lucene's `CJKBigramFilter`; other text is split like `standard@2`; lowercased |
| `chinese`, `japanese`, `korean` | Dictionary-backed CJK morphological tokenizers powered by Lindera (`cc-cedict` / `ipadic` / `ko-dic`, #814), gated behind the `cjk` Cargo feature (enabled by default in the server container image). Splits words on dictionary boundaries (e.g. `東京都に住んでいる` → `東京`, `都`, `に`, `住ん`, `で`, `いる`), keeps mixed Latin tokens unchanged (`standard@2`), preserves monotonic byte offsets and positions for phrase queries and highlighting, and records the tokenizer name in the segment footer (opening a lexical query against a CJK segment on a binary built without `--features cjk` fails loudly with HTTP 501 `not_implemented`; configuring a CJK analyzer without the feature or with an unknown dictionary fails with HTTP 400) |

| Filter | Effect |
| --- | --- |
| `lowercase` | Unicode lowercase |
| `stop` | Drop stopwords: Lucene's 33-word English list, or the field's `stopwords` (`default_stopwords` for `default_analyzer`). Applied to the query too; a query of only stopwords matches nothing |
| `stem` | English Snowball stemmer (`rust-stemmers`): `running`, `runs` and `run` all match each other |
| `stem_<language>` | Language stemmer for any of the 19 supported languages above: Snowball (`rust-stemmers`) for 18 languages (`arabic` … `tamil`, `turkish`) and a conservative Unicode NFC light suffix stemmer for `sinhala` (#946) |
| `stop_<language>` | Built-in stopword list for any of the 19 supported languages above (Snowball/Lucene lists plus curated Unicode NFC function-word lists for `sinhala` and `tamil`, #946), or the field's `stopwords` |
| `asciifolding` | Folds Latin diacritics and ligatures to ASCII, like Lucene's `ASCIIFoldingFilter`: `café`, `Müller`, `straße`, `kōttu` and `ﬁle` index as `cafe`, `muller`, `strasse`, `kottu` and `file`. Non-Latin scripts (Sinhala, Tamil, Greek, Cyrillic, Arabic, CJK) are preserved untouched. Put it after `lowercase` and before `stop` / `stem` |
| `edge_ngram` | Index-time-only prefix n-grams (#945): `edge_ngram` (defaults `1..=20`), `edge_ngram:MIN:MAX`, or `edge_ngram:MIN:MAX:preserve_original` (`1 <= MIN <= MAX <= 64`). Emits every leading character prefix in `MIN..=MAX` at the same token position (counting once toward BM25 field length so `dl`/`avgdl` are not inflated). Stripped automatically on the query side so normal queries like `"ram"` match `"ramen"` directly without expanding into unrelated prefixes |
| `synonym:<set>` | Query-time-only tenant synonym expansion (#947): references a synonym set created via `PUT /v1/synonyms/<set>` (up to 10,000 sets per tenant, 5,000 Solr rules per set, 6 tokens per phrase, 32 expansions per slot). Stripped automatically at index time so segment footers stay immutable; attach in `analyzer` or `search_analyzer` / `default_search_analyzer` and update rules live without reindexing |

`default_analyzer` covers every `Text` field the schema does not list (clients send every JSON
string as `Text`). The combined index (a query without `fields`) holds every text field's terms,
so a query matches a document if it matches one analysis of the query across its fields — e.g. a
stemmed `title` term and an unstemmed `body` term together. A `fields` query reads each listed
field with that field's own chain.

### Multilingual and mixed-script text

Choose the analyzer strategy based on whether a field's language is known ahead of time (#946):

- **Mixed-script, romanized, or unknown-language fields** (for example, a single field holding
  English, Sinhala, Tamil, and romanized dish names together): use
  `["standard@2", "lowercase", "asciifolding"]` with **no language stemmer**. `standard@2` splits
  at Unicode UAX #29 boundaries while keeping Indic vowel signs and ZWJ conjuncts (such as `ශ්‍රී`)
  intact, and `asciifolding` normalizes romanized accents (`kōttu` → `kottu`, `café` → `cafe`)
  without altering Sinhala, Tamil, Arabic, Greek, Cyrillic, or CJK characters.
- **One field per language** when the language is known: give each language its own field and
  language analyzer (`english`, `sinhala`, `tamil`, `chinese`, `japanese`, `korean`, `cjk`, etc.), and query across them with
  `fields`. Each field scores with its own postings, document lengths, and `avgdl`, and multi-field
  `AND` queries respect per-language stopwords so a stopword dropped by one language's analyzer
  (e.g. English `the` or Sinhala `සහ`) does not block matches in that language's field.
- **Cross-lingual / cross-script retrieval** (for example, an English query matching a Sinhala or
  Tamil document): pair the lexical fields below with a `Vector` field using
  `multilingual-e5-small@1` (`docs/configuration.md`) in a hybrid search.

```json
POST /v1/namespaces/catalog/schema
{
  "fields": {
    "title_en": {"analyzer": ["english"]},
    "title_si": {"analyzer": ["sinhala"]},
    "title_ta": {"analyzer": ["tamil"]},
    "body":     {"analyzer": ["standard@2", "lowercase", "asciifolding"]}
  },
  "default_analyzer": ["standard@2", "lowercase", "asciifolding"]
}
```

```json
POST /v1/namespaces/catalog/search
{
  "query_text": "නගරයේ සහ ආහාරය",
  "fields": ["title_en^2", "title_si^2", "title_ta^2", "body"],
  "max_results": 10
}
```

**Compatibility.** Each segment records the chains it was written with in its footer, and every
query is analyzed per segment with those chains, so changing the schema (or the tokenizer version)
never makes existing segments return zero hits: they answer as they were written until compaction
rewrites them, re-analyzing their stored documents under the current schema. An invalid schema is
rejected with a 400 and changes nothing.

**Why `standard` still means the legacy tokenizer.** The Unicode tokenizer is opt-in
(`standard@2`), not the new default, for three reasons: segments written with no schema stay
byte-identical to every earlier release; old segments' terms (`hello,world`) are only reachable
by the legacy reading anyway; and rollback stays safe. A binary older than this change ignores the
footer `analysis` field and analyzes every query the legacy way, so after **rolling back** it,
segments written with any non-default analyzer return wrong or missing hits for affected terms
until they are rewritten. Before rolling back past this change, remove the schema (`POST` one with
no analyzers) and run a full compaction (`POST /v1/admin/compact-namespace`) so every segment is
legacy again. Flipping the default to `standard@2` later only needs a new default here: old
segments keep their recorded version.

Throughput on the repository's Markdown (16 MB, ~2 KB documents; `cargo bench -p kosha-segment
--bench tokenizer`, Apple M5): `standard` 249 MB/s, `standard@2` 147 MB/s (0.59x),
`standard@2` + `stop` + `stem` 41 MB/s; whole segment build 61 / 50 / 28 MB/s (`standard@2`
costs 0.82x of a legacy build; the Snowball stemmer is most of the rest). All-ASCII words take a
hand-written UAX #29 fast path checked against `unicode-segmentation` by a differential test.


## Late interaction

ColBERT-style multi-vector retrieval (issue #205). Send a document's token embeddings as a
`Vector` field whose value is a JSON array of equal-length arrays, and query them with a bag of
query token embeddings:

```json
{"id": "p1", "fields": [{"name": "tokens", "field_type": "Vector",
                         "value": "[[0.12, -0.03, ...], [0.08, 0.41, ...], ...]"}]}

{"query_text": "", "max_results": 10,
 "knn": {"field": "tokens", "vectors": [[0.2, ...], [0.1, ...]], "k": 10, "num_candidates": 100}}
```

The score is `MaxSim(Q, D) = Σ_q max_d cosine(q, d)` (so it ranges up to the number of query
tokens). `vectors` implies `"scoring": "late_interaction"`; setting that with a single `vector`
searches with a one-token bag. `knn.filter`, the top-level `filter`, deletes and hybrid RRF work
as for single-vector kNN. A query whose tokens differ in dimension from the field's is a 400. At write time a field's token dimension is fixed per namespace by the first bag written to it: a document whose bag has another token dimension, or whose tokens differ in dimension from each other, is rejected with a 400.

**How it runs.** Each segment keeps, per late-interaction field, `multivec.{i}.bags` (every
token, unit-normalized f32, with a per-document offsets table so one bag is one ranged read) and
`multivec.{i}.ivf` (each token assigned to the nearest centroid of a ColBERTv2-style codebook of
about `16 * sqrt(tokens)` centroids, trained once by spherical k-means on a sample of at most 64
tokens per centroid and then frozen, two-level above 256 centroids; each posting holds its
tokens' doc ids and int8 codes; the file format is unchanged). For every query token the
`KOSHA_LATE_INTERACTION_NPROBE` (default 16) nearest postings are scored from the int8 codes,
the best `num_candidates` documents by that approximate MaxSim are re-scored exactly from their
bags, and the top `k` are kept. Probed postings are kept decoded in a per-segment LRU
(`KOSHA_LATE_INTERACTION_POSTINGS_CACHE_MAX_BYTES`, default 32 MiB, `0` disables), so a warm
query reads only bags from disk. A late-interaction query reads no single-vector column: the
searcher opens its segments as for a lexical query, and the server hydrates only the field's
`multivec` files for it, never `vector*.idx` or `vector*.offsets`. With enough probes and candidates the result is exact MaxSim
(tested against a brute-force reference). The source JSON stays in the doc store, so documents
read back as sent and compaction rebuilds the files from it; a binary older than this change
reads these segments normally, just without late-interaction hits, and its compactions drop the
`multivec` files until a newer binary compacts again.

**Cost** (`cargo bench -p kosha-query --bench late_interaction`, synthetic clustered corpus,
Apple M5). Per document, relative to its raw f32 tokens: `.bags` 1.00x, `.ivf` 0.28x, and the
source JSON in the doc store 2.55x, so about 4.8x the raw token bytes in all. With 128-dim
tokens, 64 per document, that is 32 KB raw, ~124 KB stored, against ~0.5 KB for one 128-dim
vector. Training the codebook on a sample instead of clustering every token cuts the
token-index build (Linux VM, 128 dims): 2M tokens (32,000 such documents in one segment) build in
29 s against 112 s with balanced k-means over every token, with warm p50 16.8 ms against 25.0 ms
and recall@10 0.895 against 0.930 at the default 16 probes; 8,000 documents in 4 segments build in
5.6 s against 13.9 s, recall 1.000 both. Queries: 8,000 documents x 64 tokens, 32 query
tokens: warm p50 15.3 ms, recall@10
against brute-force MaxSim 1.000 (single-vector kNN over mean-pooled tokens: 1.1 ms, but only
0.40 of the MaxSim top 10). 4,000 x 32 tokens at 64 dim, 16 query tokens: 1.9 ms. Single-vector
kNN is unchanged when the feature is unused (`knn_open_search` p50s identical to main).

**Relevance on a real corpus.** `kosha-late-interaction-eval` (in `kosha-build-segments`)
indexes a token-embedding corpus into in-process segments and reports recall@10 and nDCG@10
against qrels for three rankings: Kosha's late interaction, exact MaxSim (every posting probed,
every bag re-scored), and single-vector kNN over mean-pooled tokens, plus each one's overlap with
the exact MaxSim top 10 and p50 latency. Its input is a directory of `docs.jsonl` and
`queries.jsonl` (`{"id": ..., "tokens": [[f32; dim], ...]}` per line) and `qrels.tsv` (BEIR's
`query-id corpus-id score`, or TREC's four columns). Use the BEIR **SciFact** test split (5,183
passages, 300 queries with qrels; small enough to run on a laptop) or a slice of the
**MS MARCO** passage dev set (`qrels.dev.small.tsv` over a sample of passages that includes the
judged ones), encoded with **ColBERTv2** (`colbert-ir/colbertv2.0`, 128-dim tokens): each
passage's token matrix without padding, and each query's (32 tokens, mask-augmented) matrix.

```text
cargo run --release -p kosha-build-segments --bin kosha-late-interaction-eval -- \
  eval --corpus /data/scifact-colbertv2 --nprobe 16 --num-candidates 100 --json scifact.json
# try the harness without real embeddings:
cargo run --release -p kosha-build-segments --bin kosha-late-interaction-eval -- gen --out /tmp/li
```

`scripts/eval/colbert_encode_beir.py --out /data/scifact-colbertv2` writes that directory for a
BEIR dataset (default SciFact test) with the ColBERTv2 checkpoint, no colbert-ai package needed
(`torch`, `transformers`, `huggingface_hub`, `pandas`; about 15 minutes on an 8-vCPU CPU VM).
SciFact with those defaults (5,183 passages, 815,632 tokens, 157 per passage; 300 queries; one
segment; Linux VM, one query thread):

| method | recall@10 | nDCG@10 | overlap with exact top 10 | p50 |
|---|--:|--:|--:|--:|
| late interaction (Kosha) | 0.757 | 0.646 | 0.994 | 28.0 ms |
| exact MaxSim | 0.757 | 0.646 | 1.000 | 4,010 ms |
| single vector (mean-pooled) | 0.381 | 0.267 | 0.271 | 0.25 ms |

The probed approximation matches exact MaxSim on both metrics at 1/140 of its latency, and
roughly doubles the relevance of one pooled vector per passage. Published ColBERTv2 SciFact
nDCG@10 is 0.693; the gap is the encoder (180-token passages, no colbert-ai preprocessing), not
the index, since exact MaxSim over the same vectors scores the same. Storage on this corpus:
`.bags` 417.6 MB (1.00x the raw f32 tokens), `.ivf` 115.2 MB (0.28x), and the source JSON in
`doc_store.bin` 878 MB (2.10x).

## Native embedding

Opt-in server-side embedding (issue #209). Declare a model on a vector field in the namespace
schema, then send text for that field and `knn.query_text` instead of vectors. Both are embedded
with the same model, so the write path and the query path cannot drift apart:

```json
POST /v1/namespaces/shop/schema
{"fields": {"emb": {"type": "FIELD_TYPE_VECTOR",
                    "embedding": {"model": "text-embedding-3-small", "dims": 1536,
                                  "distance_metric": "cosine", "provider": "http"}}}}

POST /v1/namespaces/shop/documents
{"documents": [{"id": "p1", "fields": [{"name": "emb", "field_type": "Text", "value": "red trail running shoes"}]}]}

POST /v1/namespaces/shop/search
{"query_text": "", "knn": {"field": "emb", "query_text": "shoes for running", "k": 10}}
```

- **Providers** are configured per pod (`KOSHA_EMBEDDING_PROVIDERS`, see
  [configuration](../configuration.md#native-embedding)): `onnx` runs a local model without
  making an API call (including optional `query_prefix` / `document_prefix` for asymmetric models
  such as `multilingual-e5-small@1`; the release image and Kosha Cloud ship `all-minilm-l6-v2@1`
  and `multilingual-e5-small@1`), `http` calls any OpenAI-compatible
  `POST {KOSHA_EMBEDDING_URL}/embeddings` in batches, and `mock` is a deterministic hashed bag of
  words for tests. Query pods need the same settings as ingest pods;
  an `indexer` pod needs none (compaction copies vectors and never embeds). `provider` may be omitted
  for HTTP/mock (`http` when enabled, else `mock`); ONNX must be explicit.
  `distance_metric` defaults to `cosine`; `"euclidean_squared"` and `"dot_product"` are also supported (fixed at namespace creation — changing the metric on an existing namespace returns 400).
- **Ingest.** A value of an embedded field that is text (not a JSON number array) is embedded
  and replaced by its vector before the write reaches the WAL, so replay, compaction and the doc
  store hold vectors only (the text is not kept; a document reads back with its vector). A
  number array is accepted as is when it has the declared `dims`, otherwise 400. A model this
  pod has no provider for is a 501 `not_implemented` (not retryable), an unreachable or timed-out provider a 503, and a provider
  that answers with an error or the wrong dimension a 502. Nothing is written on any of them.
- **Query.** `knn` takes exactly one of `vector`, `vectors` or `query_text`. `query_text` against
  a field with no declared model is a 400. Non-kNN queries, and namespaces that declare no model,
  never touch a provider.
- **Model pinning.** The manifest persists the model as part of the namespace schema. Each
  segment also records the model in its footer
  (`vector_fields[].embedding_model`). Changing a field's model or `dims` while the namespace
  holds vectors for it (in a segment or still buffered) is a 409 (`field "emb" is indexed with
  model A; changing to B requires a reindex`); with no data it is allowed. Should a segment of
  another model still be searched, it contributes no kNN hits and is counted in
  `knn_degraded_segments`, so two vector spaces are never compared.
- **Rollback.** All new keys are optional and omitted when unused, so old manifests, footers and
  WAL records read unchanged. An older binary ignores `embedding` in a schema; text sent to it
  for a vector field fails vector parsing as it always has.

## Namespace sharding

A namespace can be split into a fixed number of shards when it is created (issue #207). Before
writing any document, set the count:

```sh
curl -X POST "$KOSHA/v1/namespaces/contracts/shards" -H "x-api-key: $KEY" -d '{"shards": 8}'
# {"namespace":"contracts","shards":8,"changed":true}
```

- `2 <= shards <= 256`. `1` means an ordinary namespace and changes nothing. Repeating the call
  with the same count is a no-op; any other count, or any count on a namespace that already holds
  documents, is a 400 — resharding is not supported yet.
- Every write route (`documents`, `flush`, `delete`, `exists`, the legacy `/index`, `/replace`)
  keeps its shape. Each document goes to shard `jump_hash(fnv1a64(id), N)`, a function of the id
  bytes and N only, so an upsert or `replace` always finds the previous version in the same shard.
  A batch spanning shards is fanned out across shards in parallel; if one shard fails, retry the
  batch (writes are keyed by id, so the retry is idempotent).
- **Large backfills: create sharded.** For large namespaces (above ~20M rows) or high-throughput
  backfills, create the namespace and call `POST /v1/namespaces/{ns}/shards` *before* the first
  write. Pick one shard per ~3,000 rows/s of sustained ingest wanted, rounded up to a power of two
  (for example, 4–8 shards for a 100M–200M-row corpus). Keep small namespaces unsharded (`1`).
- Each shard is a namespace of its own, `{tenant}/{ns}/_shard-0000` … `_shard-{N-1}`, with its own
  manifest row, segments in S3 under that prefix, WAL checkpoint, flushes and compaction. The root
  `{tenant}/{ns}` manifest records `"shards": N` and lists no segments. Shard namespaces are created
  in the control store when the count is set, inherit the namespace schema, and follow later
  `schema` changes.
- Searches read the shards as one namespace: one merged manifest over every shard's segments,
  scored with namespace-wide BM25 statistics, one top-K, one `search_after` order and one capped
  total-hit count, so results — scores, order, totals, aggregations, pagination — equal the same
  corpus in one unsharded namespace. Query pods follow every shard's manifest like any other.
- `GET /v1/namespaces/{ns}/stats` reports totals plus `shards` and per-shard `shard_stats`.
  `POST /v1/admin/compact-namespace` on the root runs one pass per shard; the other admin routes
  take a shard by its full name (`{tenant}/{ns}/_shard-0003`).
- `DELETE /v1/namespaces/{ns}` on the root deletes every shard with it (control store rows,
  write buffers, WAL records and files).

**Today's limits.** Scatter-gather runs inside one pod: every query pod still serves all shards of
a namespace, so sharding bounds per-manifest size, publish contention, flush and compaction units,
but not one pod's working set. Fanning shards out across pods, manual resharding and automatic
resharding are follow-ups. Namespaces created before this change carry no shard count and are
unchanged. A binary older than this change ignores the count: it sees the root as an empty
namespace, so don't roll back past it while sharded namespaces are in use.
