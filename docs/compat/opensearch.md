# OpenSearch / Elasticsearch compatibility

<!-- GENERATED FILE: do not edit by hand. Source: scripts/conformance/dsl/cases.yaml.
     Regenerate with `make compat-matrix`; CI fails when this file is stale. -->

**What this describes:** kosha-client (Python) and the native `/v1` API. `KoshaClient`
(`clients/python`) translates OpenSearch and Elasticsearch request bodies into native `/v1`
requests, and this matrix says what that translation does with each construct. The server's
`/opensearch/{index}/_search`, `_count` and `_msearch` routes translate the same way: CI runs
every search row through stock `opensearch-py` against them too. The TypeScript and Go SDKs send
native `/v1` bodies only; they do not translate the DSL, so this matrix does not apply to them.

Every row is a case in [`scripts/conformance/dsl/cases.yaml`](../../scripts/conformance/dsl/cases.yaml).
The conformance workflow translates each case with the client, sends it to a live server
built from the same commit, checks the outcome below (and, where the reference model covers
it, the exact ids, totals and BM25 scores), and fails if this page is out of date.
Machine-readable copy: [`opensearch.json`](opensearch.json).

| Status | Meaning |
| --- | --- |
| supported | Translated, and answered as Elasticsearch answers it: the same matching documents, with Kosha's BM25 ranking. |
| partial | Runs, with the divergence stated in the row. |
| rejected | Refused with HTTP 400 `unsupported by Kosha: ...` before anything is sent (*client*), or refused by the server (*server*). A clause is never dropped silently except where a partial row says so. |

| Checked | How CI checks the row |
| --- | --- |
| exact | Run against a live server; ids, total hits and BM25 scores equal the reference model (`scripts/conformance/oracle.py`) exactly. |
| live | Run against a live server, with the row's own checks (the translated body, hit counts, response fields, the divergence where it can be observed). |
| client | Checked in the client only: refusals happen before anything is sent; other rows need something CI does not run, such as an embedding model. |

Migrating from Elasticsearch or OpenSearch: see [the migration guide](../migration/from-elasticsearch.md).

## Summary

| Area | Supported | Partial | Rejected |
| --- | ---: | ---: | ---: |
| [Query DSL](#query-dsl) | 25 | 6 | 8 |
| [Filters (bool filter context)](#filters-bool-filter-context) | 17 | 1 | 2 |
| [Aggregations](#aggregations) | 11 | 1 | 3 |
| [Sort](#sort) | 3 | 2 | 0 |
| [Paging and totals](#paging-and-totals) | 3 | 0 | 0 |
| [Top-level search body keys](#top-level-search-body-keys) | 7 | 4 | 0 |
| [Index and document APIs](#index-and-document-apis) | 11 | 9 | 1 |

## Query DSL

| Construct | Status | Notes | Checked | Case |
| --- | --- | --- | --- | --- |
| match_all alone, or no query | supported | Matches every document, on its own or as a body with no `query`, sent as a `match_all` filter. Inside a bool next to other clauses it adds nothing, as in Elasticsearch. | exact | `query.match_all` |
| match_all as a bool filter (match every document) | supported | Matches every document; the way to list or aggregate over a whole index. | exact | `query.match_all.as_filter` |
| match | supported | The field restricts the search (Kosha `fields`). `operator` defaults to `or`, as in Elasticsearch. | live | `query.match` |
| match with operator and | supported | Every term must match. | live | `query.match.operator_and` |
| match with boost | supported | The same text in several fields is one Kosha query over those fields, each keeping its boost (`title^3`). | live | `query.match.boost` |
| match with minimum_should_match, analyzer, ... | rejected (client) | Only `query`, `operator`, `boost` and the fuzzy options (see `fuzzy`) are understood. Any other option is refused rather than ignored. | client | `query.match.unsupported_options` |
| multi_match (best_fields, most_fields, cross_fields) | partial | Field boosts are kept. **Divergence:** Every type is scored as `most_fields`: the sum of each field's boosted BM25. The matching documents are the same; the ranking differs from `best_fields` (the default) and `cross_fields`. | live | `query.multi_match` |
| multi_match over every field (`*`, `_all`) | supported | Searches every Text field. | exact | `query.multi_match.all_fields` |
| multi_match type phrase | rejected (client) | Use `match_phrase` per field instead. | client | `query.multi_match.phrase_type` |
| multi_match type bool_prefix | supported | Translates to native `match_bool_prefix` across the listed fields. | live | `query.multi_match.bool_prefix` |
| multi_match type phrase_prefix | supported | Translates to native `match_phrase` with `last_as_prefix: true`. | live | `query.multi_match.phrase_prefix` |
| match_bool_prefix (with optional fuzziness & max_expansions) | supported | Scores leading tokens with BM25 and expands the last token as a prefix (optionally fuzzy), reporting `kosha.prefix_expansions_truncated` when capped at `max_expansions`. | live | `query.match_bool_prefix` |
| match_phrase_prefix | supported | Translates to native `match_phrase` with `last_as_prefix: true` and capped prefix expansion on the last phrase token. | live | `query.match_phrase_prefix` |
| match_phrase (with slop) | supported | The same phrase in several fields (a bool should) searches any of them. | live | `query.match_phrase` |
| two different phrases in one query | partial | Each phrase is a `contains_token_sequence` filter (with `slop`) analyzed by the field's analyzer. **Divergence:** A phrase inside a boolean tree scores as the BM25 of its terms, not of the phrase's frequency. | live | `query.match_phrase.two_phrases` |
| span_near over span_term / span_multi (prefix, wildcard), nested | supported | A `spans` filter evaluated on positions, Lucene's ordered / unordered span near. Prefix and wildcard expand to at most 1024 terms per segment. | live | `query.span_near` |
| span_or, span_not, span_first | supported | The span queries in a bool, with BM25 of their terms as the score. | live | `query.span_or` |
| intervals (all_of, any_of, match, prefix, wildcard) | supported | `max_gaps` is the slop of a span near; no `filter`, `analyzer`, `use_field` or `fuzzy` rules. | live | `query.intervals` |
| the same bool over an object array without nested | supported | Without `nested`, object arrays are flattened as in OpenSearch: the two terms may match different elements, so the docs with owner01 as the lead match too (40 hits, against 20 for filter.nested). | live | `query.object_flattened` |
| wildcard | partial | One wildcard per query, with `*` and `?`. **Divergence:** The field is not applied: the pattern matches terms of every Text field, and keyword fields are never matched (this case names the keyword `status` and matches body text). Case-insensitive unless the clause sets `case_insensitive: false`; Elasticsearch is case-sensitive by default. Known engine bug: the part of a pattern before its first `*` is not anchored, so `op*` also matches `co-op`. | live | `query.wildcard` |
| knn (vector, k, num_candidates, filter) | supported | The filter runs inside the vector search, so a filtered search still returns up to k hits. | live | `query.knn` |
| knn with query_text (server-side embedding) | supported | The server embeds the text with the model the namespace schema declares for the field (native embedding). *Not run live: needs an embedding model configured on the server.* | client | `query.knn.query_text` |
| function_score | partial | `field_value_factor` and `gauss` / `exp` / `linear` decays, with `weight`, `score_mode` and `boost_mode`, become the native `rank_by` modifiers. **Divergence:** The functions rescore the best hits by text score (the `rank_by` window, at least 100), not every hit. Per-function `filter`, `random_score`, `script_score`, `max_boost`, `score_mode: first` and `boost_mode` avg / max / min are refused. | live | `query.function_score` |
| bool with must and filter | supported | Required text plus a filter tree. | exact | `query.bool` |
| bool should next to must (score-only clauses) | supported | Optional clauses never change which documents match; a score-ranked search adds each one's boost to the documents it matches (a composite `rank_by` sum). | live | `query.bool.optional_should` |
| bool should over text (at least one) | supported | One Kosha query with operator `or`. | exact | `query.bool.should_text` |
| bool must_not over text | supported | The whole bool becomes a filter tree whose text leaves are `contains_tokens` clauses, analyzed per field by the server, scored by a composite `rank_by` sum of each scoring leaf's BM25. | live | `query.bool.must_not_text` |
| bool should mixing text and filters | supported | A filter tree OR-ing a `contains_tokens` clause with the term; the term scores its boost. | live | `query.bool.text_or_filter` |
| bool minimum_should_match > 1 over text | supported | A filter tree `should` with `minimum_should_match`, scored by the sum of the matching clauses' BM25. | live | `query.bool.msm_over_text` |
| term, terms, range, exists, prefix in query context | partial | The clause runs as a Kosha filter and matches the same documents. **Divergence:** Hits get a small length-normalised constant score instead of Elasticsearch's term score (or constant 1.0), so ties are ordered differently. | exact | `query.term_level` |
| has_child, has_parent, nested with a text query inside | rejected (client) | Kosha has no parent/child joins. A `nested` query holds filters only (filter.nested); text inside an object array is not indexed per element. | client | `query.has_child` |
| query_string, simple_query_string | rejected (client) | Refused by kosha-client (rewrite as match / bool clauses); supported directly on the server's /opensearch routes. | client | `query.query_string` |
| fuzzy, and match with fuzziness | supported | Kosha's native `fuzzy` query: `fuzziness` (an edit count or `AUTO`), `prefix_length`, `max_expansions` and `transpositions`. A `match` with `fuzziness` keeps its `operator` (OR by default). | live | `query.fuzzy` |
| regexp | rejected (client) | No regular-expression scoring query (use `regex` filter instead). | client | `query.regexp` |
| ids, and term / terms on _id | supported | An `ids` filter on the document id, usable anywhere in a bool next to other clauses. | live | `query.ids` |
| constant_score, dis_max, boosting | rejected (client) | Put the clause in a bool `filter` instead. | client | `query.constant_score` |
| script_score with cosineSimilarity | partial | A kNN search on the field, filtered by the inner query. **Divergence:** Scores are Kosha's vector similarity, not the script's value, and the nearest `size + from` (at least 10) are returned rather than every hit. Any other script is refused. | live | `query.script_score.cosine` |
| script_score with another script, script, more_like_this, span_*, intervals | rejected (client) | No scripting or similarity queries. | client | `query.script_score` |
| geo_shape | rejected (client) | Arbitrary `geo_shape` queries are not supported; use `geo_bounding_box`, `geo_polygon`, or `geo_distance`. | client | `query.geo_shape` |

## Filters (bool filter context)

| Construct | Status | Notes | Checked | Case |
| --- | --- | --- | --- | --- |
| nested (path, inner bool/term/range/exists, score_mode) | supported | One element of the array has to pass the whole inner query. The inner query is a filter (term, terms, range, exists, prefix, bool); text queries inside `nested`, `inner_hits` and per-element scores (`score_mode`) are not supported. Each seeded doc n has contacts [{lead, owner n%20}, {reviewer, owner (n+1)%20}]: 20 of 400 have a reviewer owner01. | live | `filter.nested` |
| ids, and term / terms on _id | supported | An `ids` filter; ids no document has match nothing. | live | `filter.ids` |
| term | supported | Values compare as strings; booleans become "true"/"false". | exact | `filter.term` |
| term on a boolean | supported | `true` is sent as "true", the way the client stores booleans. | exact | `filter.term.boolean` |
| term / terms on _id | supported | An `ids` filter on the document id. `prefix` on `_id` is refused. | live | `filter.term.id` |
| terms | supported | Matches any value; a multi-valued field matches if any of its values does. | exact | `filter.terms` |
| terms on a multi-valued keyword | supported | A document matches if any of its values is listed. | exact | `filter.terms.multivalued` |
| range on a number (gt, gte, lt, lte) | supported | Numeric on Integer and Float fields. | exact | `filter.range.numeric` |
| range on a date | supported | ISO-8601 dates compare chronologically. | exact | `filter.range.date` |
| range with format, time_zone, relation | partial | The bounds are applied. `time_zone` shifts zone-less dates (and date-math rounding) to UTC, sent as RFC 3339 instants. **Divergence:** `format` and `relation` are dropped: bounds must be ISO-8601. Any other option is refused. | live | `filter.range.options` |
| range with date math (now-1d/d, 2024-01-01\|\|+1M) | supported | Resolved by the client when the request is translated: `+`/`-` units and `/` rounding (up for `gt` and `lte`, as in OpenSearch). | live | `filter.range.date_math` |
| exists | supported | Matches documents that have the field. | live | `filter.exists` |
| prefix (short and long form, case_insensitive) | supported | Case-sensitive by default, as in Elasticsearch. `boost` and `rewrite` are ignored; other options are refused. | live | `filter.prefix` |
| match_all as a filter | supported | A no-op next to other clauses. | exact | `filter.match_all` |
| nested bool (must, filter, must_not, should) | supported | Any depth. `should` follows Elasticsearch: required (at least one) when the bool has no must/filter, optional otherwise. | exact | `filter.bool` |
| minimum_should_match as a percentage or combination | rejected (client) | Only an integer count. | client | `filter.bool.msm_percent` |
| geo_bounding_box (top_left/bottom_right and top/left/bottom/right, incl. antimeridian) | supported | Inclusive bounding box on `GeoPoint` fields; handles antimeridian boxes (`left > right`) and prunes columnar segments via column `geo_bounds`. | exact | `filter.geo_bounding_box` |
| geo_polygon (points list or GeoJSON Polygon outer ring) | supported | Simple polygon (point list or GeoJSON `Polygon` outer ring only; holes are refused). Prunes columnar segments via `geo_bounds`. | exact | `filter.geo_polygon` |
| geo_distance | supported | Great-circle (haversine) radius filter on `GeoPoint` fields; prunes columnar segments via `geo_bounds`. | exact | `filter.geo_distance` |
| regexp, wildcard, script, geo_shape as filters | rejected (client) | Refused, never dropped; dropping a filter would return documents the caller excluded. | client | `filter.unsupported` |

## Aggregations

| Construct | Status | Notes | Checked | Case |
| --- | --- | --- | --- | --- |
| terms | supported | Buckets over keyword values. | live | `aggregation.terms` |
| metric sub-aggregations under a bucket aggregation | supported | min, max, sum, avg, value_count, percentiles and cardinality can be nested under terms, composite, histogram and date_histogram. | live | `aggregation.terms.metric_sub` |
| cardinality under a bucket aggregation | supported | Distinct values per bucket, counted exactly like the top-level `cardinality`. | live | `aggregation.terms.cardinality_sub` |
| top_hits at the top level | supported | Run by the client as a second search with the aggregation's size, from, sort and _source. | live | `aggregation.top_hits` |
| top_hits under terms | supported | Run by the client as one search per bucket; terms size x (from + size) is capped at 10,000 documents and refused above that. Under composite or histogram it is refused. | live | `aggregation.terms.top_hits` |
| bucket sub-aggregations (terms under terms, ...) | rejected (client) | Refused by kosha-client rather than ignored; nested bucket sub-aggregations are supported directly on the server's /opensearch routes. | client | `aggregation.bucket_sub` |
| composite | partial | Paginate with `after`. **Divergence:** `size` is required; Elasticsearch defaults it to 10. | live | `aggregation.composite` |
| composite without size | rejected (server) | The server answers 400 (missing field `size`). | live | `aggregation.composite.no_size` |
| histogram | supported | Numeric buckets. | live | `aggregation.histogram` |
| date_histogram (calendar_interval, fixed_interval, time_zone, bounds) | supported | Options are passed through to the server. | live | `aggregation.date_histogram` |
| cardinality | supported | Top level only; it takes no sub-aggregations. | live | `aggregation.cardinality` |
| min, max, sum, avg, value_count | supported | Single-value metrics. | live | `aggregation.metrics` |
| percentiles (percents, keyed) | supported | Top level or under a bucket aggregation. Exact up to 4,096 values per aggregation or bucket, then a DDSketch within 1% relative error. | live | `aggregation.percentiles` |
| nested, reverse_nested; terms / metrics / cardinality inside | supported | Sub-aggregations run over the elements, each counting as one document; `reverse_nested` counts the root documents of a bucket's elements. `reverse_nested` with a `path` or sub-aggregations, `nested` under a bucket, and `top_hits` inside `nested` are refused. | live | `aggregation.nested` |
| range, significant_terms, ... | rejected (client) | Any other aggregation type is refused by name. | client | `aggregation.unsupported` |

## Sort

| Construct | Status | Notes | Checked | Case |
| --- | --- | --- | --- | --- |
| sort by a field (asc / desc, string or object form) | supported | Numeric fields sort numerically, others as strings; ties break by `_id`. | exact | `sort.field` |
| sort by _score and _id | supported | `_score` sorts by BM25; `_id` sorts by document id. | exact | `sort.score_and_id` |
| sort by _geo_distance | supported | Exact haversine distance sort in the requested `unit` (`m`, `km`, `mi`, ...); each hit's `sort` array carries its computed distance. | exact | `sort.geo_distance` |
| sort by _doc | partial | Stable, so it still walks a result set exactly once. **Divergence:** `_doc` (index order) becomes `_id` ascending. | exact | `sort.doc` |
| sort with missing, mode, unmapped_type, nested | partial | Field, order and `missing` (`_first` or `_last`, by default `_last` as in OpenSearch) are applied. `unmapped_type` needs nothing: hits without the field sort as missing. **Divergence:** A custom `missing` value is refused; `mode` and `nested` are dropped, so a multi-valued field always sorts by its smallest value ascending and its largest descending (OpenSearch's default `mode`). | exact | `sort.options` |

## Paging and totals

| Construct | Status | Notes | Checked | Case |
| --- | --- | --- | --- | --- |
| from / size | supported | Offset paging. | exact | `paging.from_size` |
| search_after | supported | Cursor paging; values are sent as strings and `from` is reset to 0. | exact | `paging.search_after` |
| track_total_hits (true or a number) | supported | `true` counts exactly; a number caps the count, and `total.relation` reports whether it was reached. Without it the server's default cap applies. | live | `paging.track_total_hits` |

## Top-level search body keys

| Construct | Status | Notes | Checked | Case |
| --- | --- | --- | --- | --- |
| query | supported | See the query DSL and filter rows. | exact | `body_key.query` |
| top-level knn | supported | The older top-level form; the same as `query.knn`. | live | `body_key.knn` |
| post_filter | partial | The hits are the same as in Elasticsearch. **Divergence:** It is merged into the main filter, so aggregations are computed over the post-filtered hits too; Elasticsearch computes them before post_filter. | live | `body_key.post_filter` |
| aggs / aggregations | supported | Both spellings; sent as Kosha `aggs`. See the aggregation rows. | live | `body_key.aggs` |
| _source (false, a field list, includes / excludes) | supported | Filters the stored fields returned with each hit. | live | `body_key.source` |
| min_score | partial | Hits scoring below `min_score` are dropped from the returned page. **Divergence:** Applied by the client to each page: `hits.total` still counts them and a page can come back short. | live | `body_key.min_score` |
| highlight | partial | Every listed field is highlighted with its own or the top-level tags. `number_of_fragments` (0 for whole values), `fragment_size` and `no_match_size` are applied by the client to the marked-up values. **Divergence:** Fragments are cut around the first match of each value, on word boundaries, not by OpenSearch's sentence fragmenter. Other highlighter options (`type`, `order`, ...) are dropped; they change only the markup, never which documents match. | live | `body_key.highlight` |
| collapse | supported | One hit per value of the field. `inner_hits` and `max_concurrent_group_searches` are refused. | live | `body_key.collapse` |
| request_cache | supported | `false` bypasses Kosha's response cache (`no_cache`). | exact | `body_key.request_cache` |
| rerank (Kosha extension) | supported | Not Elasticsearch DSL. Asks the server to rerank the top hits with an external model; see `KoshaClient.rerank_spec`. *Not run live: needs a rerank provider configured on the server.* | client | `body_key.rerank` |
| suggest, rescore, script_fields, terminate_after, timeout, explain, profile, ... | partial | Not sent to Kosha. **Divergence:** Every top-level key not listed above is ignored without an error: no suggestions, no rescoring, no early termination. | exact | `body_key.ignored` |

## Index and document APIs

| Construct | Status | Notes | Checked | Case |
| --- | --- | --- | --- | --- |
| indices.create (with mappings) | partial | Creates the namespace (`POST /v1/namespaces`); plain mapping types become the namespace schema. A `keyword` multi-field (`fields: {keyword: {type: keyword}}`) is declared as `name.keyword`, and `field.keyword` in term, terms, sort and aggregations reads the parent's exact values. Custom analyzers in `settings.analysis` (standard, whitespace, keyword and `path_hierarchy` tokenizers; lowercase, stop and English stemming filters) and `english` become the field's analyzer chain; a term filter on a `path_hierarchy` field matches the path and everything below it. **Divergence:** Other `settings` are ignored (no shards, replicas or refresh interval), non-keyword multi-field mappings are left out of the schema, and an `object` or `nested` mapping becomes a keyword field holding the JSON of its values, which `get_mapping` reports as `keyword`. An analyzer, tokenizer or token filter Kosha has no equivalent for is refused with a 400. | live | `api.indices.create` |
| indices.exists | supported | True when every named namespace exists. | live | `api.indices.exists` |
| indices.get_mapping, indices.get | supported | The schema's fields with ES types, keyword multi-fields under their parent's `fields` and non-default analyzers by name (a custom analyzer by its tokenizer, e.g. `path_hierarchy`); a namespace without a schema has empty properties. Fields are never guessed. | live | `api.indices.get_mapping` |
| indices.get_settings | partial | Returns the index name. **Divergence:** Nothing else is reported; Kosha has no shard, replica or refresh settings. | live | `api.indices.get_settings` |
| indices.put_mapping | partial | Not applied; warns (`KoshaCompatibilityWarning`) and returns `acknowledged: false`, or raises under `KOSHA_COMPAT_STRICT=1`. **Divergence:** The schema is unchanged. Set the schema when creating the namespace. | live | `api.indices.put_mapping` |
| indices.refresh | supported | Makes every write searchable now (a flush). | live | `api.indices.refresh` |
| indices.flush | supported | `flush` persists buffered writes (one `/flush`). | live | `api.indices.flush` |
| indices.open, indices.close, indices.put_settings | partial | Acknowledged no-ops, as apps call them around kNN re-initialisation. `put_settings` with `analysis` warns and returns `acknowledged: false`. **Divergence:** A closed namespace stays searchable; Kosha has no shard, replica, refresh or kNN settings to change. Set analyzers at create. | live | `api.indices.open_close` |
| indices.delete | supported | Deletes the namespace and its data. `ignore_unavailable` and `ignore=404` are honoured. | live | `api.indices.delete` |
| index (one document) | supported | Upserts by id. `refresh=true` / `wait_for` makes it searchable on return. | live | `api.index` |
| bulk / helpers.bulk | partial | index, create and update actions; an update with `script`, `upsert`, `doc_as_upsert` or `scripted_upsert` runs on the server (#719), and an unsupported script is an item error with status 400 that writes nothing. **Divergence:** `delete` actions are not applied: each comes back as an item error with status 501. Scripted updates are applied after the other actions of the request. | live | `api.bulk` |
| get, mget | partial | A one-hit search per id, so it sees what search sees. **Divergence:** A missing document returns `found: false` instead of raising NotFoundError. | live | `api.get` |
| count | supported | Counts the documents matching the query, exactly; every document without one. | live | `api.count` |
| msearch | supported | Runs as one search per body, in order; a failed search becomes an error item and the others still run. | live | `api.msearch` |
| search | supported | The translator described by every row above; the response has the OpenSearch shape. | live | `api.search` |
| update (doc, script, upsert, scripted_upsert) | partial | Merges a partial `doc`, or runs the script on the server, atomically per request (#719): array add/remove/de-duplicate, `if`/`else`, `ctx.op = 'noop'` (nothing is written), string methods, merging objects from `params`, `upsert`, `scripted_upsert` and `doc_as_upsert`. **Divergence:** Scripts are a sandboxed Painless subset: a construct outside it (other classes and methods, `try`, `instanceof`, stored scripts) is refused with a 400 naming it, and nothing is written. `ctx.op = 'delete'` is refused. `_version` is not tracked. | live | `api.update` |
| delete_by_query | supported | The query must translate as a filter; a text query is refused rather than over-deleting. | live | `api.delete_by_query` |
| update_by_query, tasks.get | partial | The script runs on the server per document, in batches of 1,000 written all-or-nothing; runs synchronously, or as a task polled with `tasks.get`. **Divergence:** The same Painless subset as `update`. `wait_for_completion=false` runs the update before answering; the task result is kept in memory on the writer and lost on restart. | live | `api.update_by_query` |
| scroll, clear_scroll, create_pit, delete_pit, delete_all_pits | partial | Scroll and point-in-time ids carry their cursor, so they work on any server until their keep-alive (at most 1d) runs out. **Divergence:** Not a snapshot: later pages see writes made since the cursor opened. `clear_scroll` and `delete_pit` cannot revoke an id before it expires. | live | `api.scroll` |
| ping | supported | True when the server answers. | live | `api.ping` |
| delete (by id), exists, create, reindex, aliases, point in time, ... | rejected (client) | Not on KoshaClient (AttributeError). There is no delete by id (`delete_by_query` takes a filter on fields, not `_id`); copy indices with scripts/copy_es_to_kosha.py. | client | `api.not_implemented` |
