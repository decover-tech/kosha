# Kosha API changelog

Changes to the public HTTP/JSON contract, keyed by the contract revision
(`info.version` in `api/openapi/v1/kosha.openapi.json`). The revision is
independent of the server's crate version; see `docs/api/versioning.md`.
`make api-check` fails when the spec changes without a new heading here.

Sections: Added, Changed, Deprecated, Removed.

## [1.20.0]

### Added

- `POST /v1/namespaces/{namespace}/reindex` (admin scope): rewrite now the
  segments written before a field's indexing was enabled (`indexed: false`
  cleared, or a store-only field removed from the schema). Optional body
  `{"fields": [...], "async": true}`; 202 when a pass started in the
  background, 200 otherwise.
- Error code `field_reindex_pending` (409, not retryable): a search, count,
  sort, aggregation, collapse, kNN filter or delete-by-query names a field
  that some segments still hold store-only, so the answer would leave their
  documents out. `details.field` and `details.segments_pending` say which and
  how many. Before, such a request answered 200 with those documents
  silently missing.
- `reindex_pending` (pending segments per field) in
  `GET /v1/namespaces/{namespace}/stats`, absent when none is pending.


### Changed

- A search shed because one segment file or range it needs is larger than
  the whole per-request hydration limit (`KOSHA_HYDRATE_REQUEST_MAX_BYTES`)
  is now told apart from a transient hydration shed: still 429
  `overloaded`, but with `details.reason` (and the deprecated top-level
  `reason`) `"query_exceeds_hydration_ceiling"`, `retryable: false` and no
  `Retry-After` / `retry_after_ms`. No retry of the same search on the same
  pod can fetch that file, so it no longer invites one; it can be answered
  only once the file is local on the pod (for example after warmup) or the
  limit is raised. Every other hydration shed keeps `"search_hydration_limit"`,
  retryable, with `Retry-After`, including a whole-file fetch standing in for
  a failed range read. Before, both were `search_hydration_limit`,
  `retryable: true`. This splits a new condition out of an existing one
  rather than flipping `retryable` for an unchanged one; see
  [errors](../docs/api/errors.md#searches-over-the-hydration-limit). Clients
  that honour `retryable` (kosha-client 0.3+) stop retrying it.

## [1.18.0]

### Added

- Opt-in `return_read_token` on native document writes and `read_token` in
  their responses for local, unsharded WAL-backed writers. POST search accepts
  `read_after` and requires explicit manifest/tail coverage of that position;
  it fails instead of falling back to an older view. See
  [read snapshots](../docs/read-snapshots.md) for scope and rollout behavior.

## [1.17.0]

### Added

- `Uint` and `Bytes` field types (#825). `field_type: "Uint"` takes a decimal
  integer from 0 to 9223372036854775807 (larger values, signs and fractions
  are rejected with 400) and is stored as a canonical `Integer`, so `term`,
  `terms`, `range`, sorts and aggregations treat it as one. `field_type:
  "Bytes"` takes base64 (standard or URL-safe alphabet, padded or not; other
  values are rejected with 400), is stored and returned as standard padded
  base64, and is never indexed: no filter, sort or aggregation sees it.
- Non-negative integer document ids on every route that takes ids (#825):
  `columns.id` on writes, the `ids` filter clause, `ids` and `items[].id` on
  `/delete`, `ids` on `/exists` and on `/update`. As on documents, an integer
  names the same document as its decimal string (`1` and `"1"`; in
  `columns.id` they are duplicates).

## [1.16.0]

### Added

- Native Euclidean (`euclidean_squared`) and dot-product (`dot_product`) vector
  distance metrics (#815): `NamespaceSchema.embedding` (`{"distance_metric": ...}`)
  and per-field `FieldSchema.embedding.distance_metric` (immutable once set;
  changing a metric returns `400 invalid_argument`), native unnormalized SPFresh
  k-means / coarse centroid / i8 / RaBitQ / f16 / f32 index storage and search,
  `knn.scoring: "dot_product"`, and raw `ScoredDocument.distance` (`_distance`
  on OpenSearch routes) with monotone `score = 1 / (1 + d^2)`.
- Dictionary-backed CJK tokenizers (`chinese` / cc-cedict, `japanese` / ipadic,
  `korean` / ko-dic) behind the optional `cjk` Cargo feature (#814), with
  accurate byte-offset highlighting and explicit `501 not_implemented` when
  requested on a server built without `cjk`.
- Regex filter clause (`{"regex": {"field": "...", "value": "..."}}` and
  `{"regex": {"<field>": "..."}}`) across `filter`, `knn.filter`, `/delete`,
  and OpenSearch `regexp` queries (#813), bounded by `KOSHA_REGEX_MAX_LEN` and
  accelerated via literal-prefix range pruning over sorted dictionary ordinals.
- Organization-scoped IP allowlists (`GET`/`POST /v1/admin/orgs/{org}/ip-allowlist`)
  with per-key override / inheritance, key-rotation preservation, RFC 9110
  joined `X-Forwarded-For` parsing, and pre-authorization enforcement (#812).
- Multi-cloud `ObjectStore` backend with native Google Cloud Storage JSON API v1
  (`KOSHA_OBJECT_STORE=gcs`, `KOSHA_GCS_BUCKET`, `KOSHA_GCS_ENDPOINT`, GCP ADC
  and GKE Workload Identity, resumable uploads, ranged reads, `ifGenerationMatch`
  conditional writes, server-side `/rewriteTo/` copy, and `versions=true`
  erasure) (#816).

## [1.15.0]

### Added

- `PATCH /v1/namespaces/{namespace}/metadata` (#808): pins or unpins a
  namespace to `replicas` dedicated warm query replicas (alongside the existing
  `POST` alias), enforces per-plan `max_pinned_replicas`, and rejects pod disk
  over-commit with `409 conflict`.
- `NamespacePinning` status fields on `GET`/`POST`/`PATCH
  /v1/namespaces/{namespace}/metadata` and `GET /v1/namespaces/{namespace}/stats`
  (#808): `status` (`ready` | `warming` | `degraded` | `unconfigured`),
  `ready_replicas`, `utilization` (queries/s per replica), and per-replica
  `replica_states`.
- Error code `private_network_required` (HTTP `403`, #807) for private-only
  organization network policies enforced via AWS PrivateLink PROXY protocol v2
  VPCE ID TLVs (`GET`/`POST /v1/admin/orgs/{org}/network-policy`).

## [1.14.0]

### Added

- Version-checked deletes and direct ID deletes on
  `POST /v1/namespaces/{namespace}/delete` (#948): accepts `ids` (with
  optional `condition` + `versions` map) or `items: [{"id", "version"}]`
  with `condition` (`field`, `op`: `lt` | `lte` | `eq`, `ref: "new"`),
  returning per-item `results: [{"id", "status": "applied" | "skipped" | "unchanged"}]`.
  Applied conditional deletes persist versioned tombstones in the WAL and
  manifest (retained for `KOSHA_VERSIONED_TOMBSTONE_GRACE`, default `7d`,
  pruned during compaction) so stale out-of-order upserts or replaces
  cannot resurrect deleted IDs.
- `"unchanged"` status in `WriteItemResult.status` (#948): retrying an
  identical conditional `op: "lt"` upsert, replace, or version-checked
  delete at the exact same version reports `"unchanged"` instead of
  `"skipped"`.

## [1.13.0]

### Added

- Tenant-scoped user-defined synonym sets (#947): `PUT /v1/synonyms/{name}`,
  `GET /v1/synonyms` (paginated with `limit`, `after`, `prefix`),
  `GET /v1/synonyms/{name}`, and `DELETE /v1/synonyms/{name}` (`409 Conflict`
  when still referenced by any namespace schema). Supports Solr equivalence
  (`a, b, c`) and explicit one-way (`a => b`) rules, including multi-word
  phrases (up to 6 tokens), expanded at query time with Lucene-style blended
  DF scoring.
- Query-time `"synonym:<set>"` token filter in `FieldSchema.analyzer` and
  `NamespaceSchema.default_analyzer`, plus optional query-time overrides
  `FieldSchema.search_analyzer`, `FieldSchema.search_stopwords`,
  `NamespaceSchema.default_search_analyzer`, and
  `NamespaceSchema.default_search_stopwords` (#947). Changes take effect online
  without reindexing existing segments.

## [1.12.0]

### Added

- `match_bool_prefix` on `POST /v1/namespaces/{namespace}/search` (#945):
  scored search-as-you-type query scoring leading tokens with BM25 and
  expanding the last token as a prefix (with optional `fuzziness`,
  `prefix_length`, `transpositions`, and `max_expansions`).
- `match_phrase.last_as_prefix` and `match_phrase.max_expansions` (#945):
  phrase-prefix matching on the last phrase token.
- `prefix_expansions_truncated` in `SearchResponse` (#945): reports whether
  prefix term expansion hit `max_expansions` in any segment.
- Index-time-only `edge_ngram[:MIN:MAX[:preserve_original]]` token filter
  in `FieldSchema.analyzer` (#945).
- `POST /v1/namespaces/{namespace}/complete` (beta, #945): top-N distinct
  values of a filterable string field matching a prefix, ranked by an
  optional numeric `weight_field` (or live `doc_count`).

## [1.11.0]

### Added

- `geo_bounding_box` (corner and edge forms, including antimeridian crossing)
  and `geo_polygon` (point list or GeoJSON `Polygon` outer ring) filters on
  `GeoPoint` fields, working in `filter`, `knn.filter`, and `/delete` (#944).
- `_geo_distance` sort (`{"_geo_distance": {"<field>": {lat, lon}, "order": "asc", "unit": "km"}}`),
  and `sort` values on `ScoredDocument` hits returning each hit's sort key
  values (including computed distance in the requested unit) whenever `sort`
  is specified (#944).

## [1.10.1]

### Added

- `pinning` in the `GET /v1/namespaces/{namespace}/stats` response (#808):
  the namespace's pinning, or `null` when it is not pinned. The server
  already sent it; the spec now lists it.

## [1.10.0]

### Added

- `POST /v1/namespaces/{namespace}/hint_cache_warm` (#770): start warming a
  namespace before its first query; answers with `status` `accepted`,
  `already_hinted` or `busy` (at most two passes per pod), or 404 for an
  unknown namespace.
- Language analyzers and `stem_<language>` / `stop_<language>` filters for
  18 Snowball languages (#804).
- `POST /v1/namespaces/{namespace}/_debug/recall` (#805): kNN recall of the
  index against an exact search, over sampled or given query vectors.
- `knn.exact` (#805): score every document the filters let through exactly
  instead of probing the vector index.
- `GET`/`POST /v1/namespaces/{namespace}/metadata` (#808): namespace
  pinning, `{"pinning": {"replicas": N}}` (1 to 16; `0` or `null`
  unpins, admin key). A shared-pool query pod forwards searches of a
  pinned namespace to the pinned pool (`KOSHA_PINNED_POOL_URL`) and serves
  them itself when that pool is unreachable.
- Private-only organizations (#807): tenants on
  `KOSHA_PRIVATE_ONLY_TENANTS` get 403 `permission_denied` unless the
  request comes from `KOSHA_PRIVATE_NETWORK_CIDRS` (the AWS PrivateLink /
  GCP PSC subnets). See k8s/README.md.
- `SparseVector` document fields and `sparse_knn` search (#806): exact
  dot-product search over `{"indices": [..], "values": [..]}` vectors,
  with an optional `filter`.

## [1.9.0]

Phase T OpenSearch application compatibility, continued.

### Added

- The `spans` filter clause: positional span queries (`term`, `match`,
  `prefix`, `wildcard`, `near`, `or`, `not`, `first`) over a text field's
  positions, OpenSearch's `span_*` and `intervals` queries (#716).
- The `nested` filter clause, `{"nested": {"path": ..., "query": ...}}`:
  one element of the object array at `path` has to pass the whole inner
  filter, OpenSearch's `nested` query (#717).
- The `nested` aggregation, `{"nested": {"path": ...}, "aggs": {...}}`,
  running any aggregation over the elements of the object arrays at
  `path`, and `reverse_nested` (`{}`) inside it, counting root documents
  (#717).
- `POST /v1/namespaces/{namespace}/update` (`UpdateDocuments`): update
  documents by id with a script (a sandboxed Painless subset) or a partial
  `doc`, with `upsert`, `scripted_upsert` and `doc_as_upsert`, executed on
  the server in one all-or-nothing write; `ctx.op = 'noop'` writes nothing
  (#719).
- OpenSearch-shaped search routes outside `/v1`: `GET|POST
  /opensearch/{index}/_search`, `_count` and `_msearch`, and `GET /opensearch`
  (cluster info). They take OpenSearch request bodies and answer OpenSearch
  responses, so a stock client works with `url_prefix="opensearch"`. The API
  key may be sent as the HTTP Basic password (#722).
- OpenSearch-shaped document routes: `PUT|POST /opensearch/{index}/_doc[/{id}]`,
  `PUT|POST /opensearch/{index}/_create/{id}`, `GET|HEAD|DELETE
  /opensearch/{index}/_doc/{id}`, `POST /opensearch/{index}/_update/{id}`,
  `GET|POST /opensearch[/{index}]/_mget`, `POST /opensearch[/{index}]/_bulk`
  and `POST /opensearch[/{index}]/_refresh`, answered as OpenSearch does
  (`created` / `updated` / `deleted`, 404 for a missing document, 409 for an
  existing `_create` id, per-item `_bulk` statuses) (#722).
- `source_includes` / `source_excludes` entries may use `*` wildcards
  (`meta.*`, `*_at`), as OpenSearch `_source` filters do; before, they matched
  field names literally (#722).
- OpenSearch-shaped index routes: `PUT|HEAD|GET|DELETE /opensearch/{index}`,
  `GET|PUT /opensearch/{index}/_mapping`, `GET|PUT /opensearch/{index}/_settings`,
  `POST /opensearch[/{index}]/_flush`, `POST /opensearch/{index}/_open|_close`
  and `HEAD /opensearch/{index}/_doc/{id}`. `mappings` become the namespace
  schema as `KoshaClient`'s `indices.create` builds it; an existing index is
  400 `resource_already_exists_exception`; put-mapping and analysis settings
  are answered `acknowledged: false` (not applied); open/close are no-ops.
  Creating, deleting and changing an index needs the admin scope, as
  `POST /v1/namespaces` does (#722).
- OpenSearch-shaped `POST /opensearch/{index}/_delete_by_query`,
  `POST /opensearch/{index}/_update_by_query` and `GET /opensearch/_tasks/{id}`.
  A delete needs a query that translates as a filter; an update runs its
  script on the server in batches of 1,000 over a snapshot of the matches.
  `wait_for_completion=false` answers once the update has run, with a task
  id whose result `_tasks` returns from the writer pod. `max_docs`, `routing`
  and `slices` are refused (#722).
- OpenSearch-shaped scroll and point in time: `_search?scroll=`,
  `POST`/`DELETE /opensearch/_search/scroll`,
  `POST /opensearch/{index}/_search/point_in_time`, a `pit` search on
  `POST /opensearch/_search`, and `DELETE /opensearch/_search/point_in_time`
  (and `/_all`). The id carries the cursor, so it works on any server until
  its keep-alive (at most `1d`) runs out. Pages see writes made since the
  cursor opened, and clearing an id does not revoke it (#722).

## [1.8.1]

### Changed

- `path_hierarchy` is listed among the analyzers a text field may use
  (#721).

## [1.8.0]

### Added

- Column-oriented upserts on `POST /v1/namespaces/{namespace}/documents`
  (#811): `columns` (field name to a value array, with a required `id`
  column) and `types` (field name to type) instead of `documents`. The
  rows written are the same as sending them in `documents`.
- Client IP allowlists (#812): `GET`/`POST /v1/admin/tenants/{tenant}/ip-allowlist`
  and `/v1/admin/api-keys/{key_id}/ip-allowlist` with `{"cidrs": [..],
  "force": bool}`. A tenant-key request from outside its tenant's list or
  its key's list gets 403 with the new error code `ip_not_allowed`. An
  empty list allows every address.
- `regex` filter clause (#813): `{"regex": {"path": "^src/.*\\.rs$"}}` or
  `{"regex": {"path": {"value": "..", "case_insensitive": true}}}`. Rust
  `regex` syntax, unanchored; look-around, backreferences and patterns over
  1024 bytes are a 400.
- `cjk` analyzer (#814): bigrams Chinese, Japanese and Korean text; other
  scripts split like `standard@2`.
- `knn.scoring: "euclidean_squared"` (#815): kNN ranked by squared
  Euclidean distance on the raw vectors, similarity `1 / (1 + d²)`;
  candidates from the cosine index, rescored exactly.

### Changed

- `documents` on `IndexDocumentsRequest` is no longer required; it is
  required unless `columns` is given.

## [1.7.0]

Phase T OpenSearch application compatibility.

### Added

- `contains_tokens` takes `text` (analyzed with the field's analyzer per
  segment, instead of pre-split `tokens`) and `minimum_should_match`;
  `contains_token_sequence` takes `text` and `slop` (#715).
- `rank_by` composite `filter` clauses may have weight `0` (#715).
- The `ids` filter clause, `{"ids": {"values": [...]}}`, matching document
  ids (#720).
- `missing: "_first" | "_last"` on a sort field (#720).

## [1.6.0]

### Added

- `disable_backpressure` on `IndexDocumentsRequest` and
  `ReplaceDocumentsRequest` (#819): skips the unindexed-backlog 429 for
  bulk loaders that accept eventual consistency.
- `max_token_length:N` analyzer filter (#820): drops tokens longer than
  `N` characters (1 to 65535); a dropped token keeps its position.
- Base64 vectors (#822): a `vector` field value or a `knn.vector` may be a
  standard base64 string of little-endian `f32`s instead of a JSON array.
  Bad base64, a length that is not a multiple of 4 bytes, and NaN/Inf are
  rejected with 400.
- `NamespaceSchema.read_only` (#823): while set, writes and deletes to the
  namespace return 403 `PERMISSION_DENIED`; searches and reads still work.
- `explain` on search (#821): `"explain": true` adds `plan` to the
  response (retrieval kind, WAND vs exhaustive BM25, kNN mode/cutoff and
  segment counts, range-pruned segments). Hits are unchanged.
- `compute` on search (#824): up to 256 named `vector_dist` values
  (cosine distance or `euclidean_squared`) evaluated on the returned page
  and returned per hit as `computed`.
- Non-string ids and `Uuid` fields (#825): a document `id` may be a
  non-negative integer, stored as its decimal string (`1` and `"1"` are the
  same document). `field_type: "Uuid"` values are validated and stored as
  canonical lowercase hyphenated `Keyword`s; `term`/`terms` filters must
  use that canonical form. `uint` and `bytes` types are not implemented yet.

## [1.5.0]

### Added

- `ingest` on `GET /v1/namespaces/{namespace}/stats` (#785): on a writer pod,
  the namespace's flush passes (count, segments and documents written, last
  pass time) and manifest publications (count, last and slowest time,
  segments in the last one) since the pod started.

## [1.4.1]

### Added

- `honours_indexed` on `NamespaceSchema` (#727): the marker 1.4.0 servers
  already return on schemas they set, now declared in the contract.

## [1.4.0]

Phase U turbopuffer query primitives.

### Added

- `POST /v1/namespaces/{namespace}/msearch` (#730, beta): up to 64 searches
  over one manifest snapshot, answered in order with per-query errors and
  admitted as that many queries.
- `condition` on `/documents` and `/replace` (#729): write a document only
  when the stored version's field compares `lt` / `lte` / `eq` to the
  incoming one, or when the id is absent; `results` reports each document
  `applied` or `skipped`.
- `rank_by: {"sum" | "max": [...]}` (#728): composite lexical ranking over
  per-field BM25 clauses and constant-score filters.
- `contains_tokens` and `contains_token_sequence` filter clauses (#726).

### Changed

- A schema field with `indexed: false` (#727) is stored only: new segments
  build no postings, columns or vectors for it, and a query, filter, sort
  or aggregation naming it is a 400. A field that leaves `indexed` out is
  indexed (the canonical schema now spells it `true`, not `false`), and
  schemas set from 1.4.0 carry `"honours_indexed": true`. Schemas stored
  earlier have `indexed: false` as the old proto default, so it is ignored
  there; a schema PUT that repeats such a stored `false` drops it.

## [1.3.0]

Phase R agent developer experience (#689).

### Added

- `GET /v1/whoami` (#693, beta): the tenant and key a request authenticated
  as (masked key, scopes, namespaces), plan and account state.
- `GET /v1/embedding-models` (#692, beta): the embedding models a schema may
  declare on this deployment, with provider, dimensions and metric.
- `NamespaceSchema.default_operator` (#682): `"and"` or `"or"`, the
  operator of a search that names none.

### Changed

- Namespace creation and schema updates reject an embedding declaration this
  deployment cannot serve with 400, naming the available models (#692);
  before, the first write failed with 501.
- A strong search during a manifest publication waits up to
  `KOSHA_STRONG_PUBLICATION_WAIT_MS`, then serves the published manifest with
  `consistency_fallback` instead of returning 503 (#690).
- `SearchRequest.operator` is documented as defaulting to `"and"`, which the
  server has always done (#682).

## [1.2.0]

Phase L agent retrieval (#589).

### Added

- `POST /v1/namespaces/{namespace}/read` (#586, beta): one stored field of
  one document by `id` or keyword `path`, whole or as `lines`, `page`
  (form-feed separated) or `bytes`, capped at `max_bytes`, with line, page
  and byte references.

## [1.1.0]

Phase H control plane (#345–#349). All new operations are beta.

### Added

- Self-serve tenant API keys (#346): `GET`/`POST /v1/api-keys`,
  `POST /v1/api-keys/rotate`, `POST /v1/api-keys/revoke` (an
  `admin`-scoped key manages its own tenant's keys).
- Namespace exports (#347): `POST`/`GET /v1/namespaces/{namespace}/exports`,
  `GET`/`DELETE /v1/namespaces/{namespace}/exports/{id}` and
  `GET /v1/namespaces/{namespace}/exports/{id}/download` (JSONL parts).
- Billing self-service (#349): `POST /v1/billing/checkout`,
  `POST /v1/billing/portal`, and Stripe's
  `POST /v1/billing/webhooks/stripe` (signed by Stripe, no API key).
- Response fields (#347): `changes` on `PUT /v1/namespaces/{namespace}/schema`
  (the online changes applied); `deletion` on `DELETE .../branch`;
  `acks_required`, `storage_verified` and `exports_deleted` on deletion
  records, whose `scope` may also be `branch` or `migrated`.
- Admin document: `POST /v1/admin/billing/dunning` and
  `POST /v1/admin/billing/catalog/reload`.

## [1.0.0]

v1 is GA (#350, ADR-350 §a, §d). From this revision on, a breaking change
to a stable operation needs `/v2`, and CI's `oasdiff breaking` gate
enforces it on the public document.

### Added

- `x-kosha-error-codes` on every operation of both documents: the
  `ErrorResponse.code` values it can return, for typed SDK errors.
- Shared `408 request_timeout`, `501 not_implemented` and
  `502 upstream_error` responses; the admin document also gains `408`,
  `413` and `501`. `408` and `502` declare `Retry-After`, and so does
  `409` in both documents (sent with `write_conflict`; on the admin
  document, an import that loses a manifest race). The admin `404` also
  names `namespace_not_found` (the namespace maintenance routes).
- `details.reason: "unindexed_backlog"` on the write-backpressure 429.
- `GET /v1/healthz` and the errors sent before a request reaches its
  handler (413 body cap, 408 body timeout, 503 capacity) carry
  `X-Request-Id` (the caller's) and `Kosha-Api-Version` like every other
  response.
- Admin document: the `X-Kosha-Actor` header parameter on every
  `/v1/admin/users` and `/v1/admin/orgs` operation (act for that user under
  their organization role; empty is `400`). Every other admin route answers
  `403` when the header is present.

### Changed

- An embedding model this server has no provider for is
  `501 not_implemented`, not retryable (was `503 unavailable`, retryable,
  which a retry-on-`retryable` client loops on). Admin routes that need a
  backend the server lacks (the `postgres` or `s3` feature, `DATABASE_URL`,
  S3, API keys) are `501 not_implemented` (were `400 invalid_argument`).
- `DELETE /v1/namespaces/{namespace}` on a missing namespace is
  `namespace_not_found`, like every other route (was `not_found`).
- The connection-capacity 503 says `details.reason: "connection_limit"`.
- The write-backpressure 429 sends one `Retry-After` (it sent two).
- Error messages no longer carry internal I/O, S3 or Postgres text, the
  ingest pod's address, or the tenant prefix of a namespace; those stay in
  the server log, keyed by `request_id`.
- A namespace in a URL path or in legacy `GET /search?ns=` is decoded as
  UTF-8 percent-escapes, and `+` in a path is a literal plus. Servers
  before #350 decoded each `%XX` byte as one Latin-1 char and `+` as a
  space, so a request for `café` (`caf%C3%A9`) or `c++` reached `cafÃ©` or
  `c  `. A namespace created under such a name stays reachable by the same
  request while no namespace with the UTF-8 name exists; the server logs a
  warning each time. Rename those namespaces.
- A `/v1/namespaces/{namespace}/...` request body that is not a JSON
  object is `400 invalid_argument` (a JSON array was passed through, and
  could name a namespace other than the path's).
- A new namespace or branch name is at most 120 bytes, and a new API
  key's tenant id at most 80 bytes (`400 invalid_argument` when it is
  created: explicitly, as a branch, or by a first write). A longer name
  was accepted, and with a long tenant id its writes then failed to flush
  ("File name too long"). A namespace created before the limit with a
  longer name stays reachable: it can still be searched, written and
  deleted.
- A `/` in the query string no longer moves where the server reads the
  namespace from a `/v1/namespaces/{namespace}...` path, so it cannot
  carry a reserved name (`_shard-NNNN`) or `..` past validation.

## [0.10.0]

One error model on every route (#350, ADR-350 §b; table in
`docs/api/errors.md`).

### Added

- `ErrorResponse.code` (26 stable codes), `retryable`, `retry_after_ms`,
  `request_id` and `details` on every error body. `error` stays a string.
- `X-Request-Id` (the caller's, sanitized, or generated) and
  `Kosha-Api-Version` on every response. Every retryable error carries
  `Retry-After`, including control-store, hydration and forwarding 503s.
- A query pod relays the ingest pod's `Retry-After`, `X-Request-Id`,
  `Allow` and deprecation headers, and sends it its request id.
- `402 payment_required` documented on the public operations.

### Changed

- Tenant quota refusals move off 429: `namespace_quota_exceeded`,
  `doc_quota_exceeded` and `vector_dims_exceeded` are `403` and
  `body_too_large` is `413 payload_too_large`, none retryable (they were
  429 with a 60 s retry, which a retry-on-429 client loops on). Rate limits
  stay retryable 429s. Alerts on the 429 rate will drop.
- An invalid filter is `400 invalid_query` (was a 500).
- Not-found messages name the namespace without its tenant prefix.

### Deprecated

- The top-level `reason` and `limit` on tenant-limit refusals, `reason` on
  overload 429s, and `reason`/`plan`/`state` on 402s: use `code` and
  `details`.

## [0.9.0]

The first published contract (#350). Pre-1.0: corrections that make the
spec match the wire may still change it.

### Added

- `api/openapi/v1/kosha.openapi.json` (public) and
  `api/openapi/v1/kosha-admin.openapi.json` (operator, beta), generated from
  `proto/kosha/v1/*.proto` by `make openapi`.
- `POST /v1/namespaces/{namespace}/replace`: the `/v1` form of legacy
  `POST /replace` (replace by id, merging partial documents).
- `POST /v1/namespaces/{namespace}/exists`, `.../shards`, `GET /v1/usage`
  and `GET /v1/billing` are now in the spec (they were served but
  undocumented).

### Changed

- The proto describes the JSON the server speaks: `aggs` (not
  `aggregations`), `bm25_params: {k1, b, stats}` (not `bm25_k1`/`bm25_b`),
  the search fields that were missing (`search_after`, `operator`,
  `exact_total_hits`, `total_hits_cap`, `no_cache`, `collapse`,
  `source_includes`/`source_excludes`, `max_staleness_seconds`, ...),
  lowercase enum strings (`"strong"`, `"lexical"`), PascalCase document
  field types (`"Text"`), and counts as JSON integers.
- A known `/v1` path called with a method it does not take answers
  `405 Method Not Allowed` with an `Allow` header (was 404).
- `GET /v1/stats` moved to the admin document; it always required the
  admin credential.
