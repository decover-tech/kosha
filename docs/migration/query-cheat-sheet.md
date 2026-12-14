# Query and filter cheat sheet

Side-by-side translations of the patterns most applications use, from
Elasticsearch / OpenSearch, Turbopuffer and LanceDB to Kosha's native `/v1`
HTTP API and the Python (`kosha-client`) and TypeScript (`@decover/kosha`)
SDKs. Back to the [migration hub](README.md).

If you would rather not rewrite queries yet:

- Elasticsearch / OpenSearch clients can talk to `kosha-server`'s
  OpenSearch-compatible routes (`/_search`, `/_bulk`, ...) or go through the
  Python `KoshaClient` adapter. What translates is in the
  [compatibility matrix](../compat/opensearch.md); run
  `kosha migrate analyze-queries` on a query log first
  ([guide](from-elasticsearch.md#1-analyze-your-query-log-up-front)).
- Turbopuffer clients can switch to the drop-in adapters
  `kosha_client.compat.turbopuffer` and `@decover/kosha/compat/turbopuffer`
  ([guide](from-turbopuffer.md#5-swap-to-the-drop-in-client-adapter)).

The Kosha snippets below were run against `kosha-server` from this repository.
The Python blocks marked `<!-- tested -->` run in order in one scope, so you
can re-check them with
`python clients/examples/quickstart/doc_snippets.py docs/migration/query-cheat-sheet.md`
(it needs `KOSHA_HOST`, `KOSHA_API_KEY` and an installed `kosha-client`).

## Conventions and differences that change results

| Topic | Elasticsearch / OpenSearch | Turbopuffer | LanceDB | Kosha |
| --- | --- | --- | --- | --- |
| Multi-word text query | `match` ORs terms | `BM25` scores the union | FTS ORs terms | `query_text` **ANDs** terms unless `operator: "or"` (or the namespace's `default_operator`) |
| Result size | `size` | `top_k` | `.limit(n)` | `max_results` (SDK `limit`) |
| Filter values on the wire | JSON types | JSON types | SQL literals | strings (`"50"`); the SDK `F` builders convert |
| Vector distance | per-field `similarity` / `space_type` | `distance_metric` | `metric` | cosine by default; `knn.scoring: "euclidean_squared"` re-scores by L2 |
| Read-your-writes | `refresh` / `?refresh=wait_for` | strongly consistent by default | after `add` returns | `consistency: "strong"` (default) sees every acknowledged write; no flush needed |
| Hits | `hits.hits[]._id`, `_score`, `_source` | `rows[].id`, `$dist` | DataFrame rows, `_distance` / `_score` | wire `results[].doc_id`, `score`, `fields`; SDK `hits[].id`, `score`, `document` |

Examples use a namespace `products` with `title` / `body` (Text), `category`,
`sku`, `status` (Keyword), `price`, `version` (Integer), `updated_at` (Date) and
an 8-dimensional `emb` vector. Real embeddings are usually 384 to 1536 wide.

<!-- tested -->
```python
from kosha_client import F, Kosha

kosha = Kosha()  # KOSHA_HOST, KOSHA_API_KEY
products = kosha.namespace(
    "products",
    types={"category": "keyword", "sku": "keyword", "status": "keyword",
           "price": "integer", "version": "integer", "updated_at": "date", "emb": "vector"},
)
products.upsert([
    {"id": "p1", "title": "Wireless noise cancelling headphones", "body": "Over-ear, 30 hour battery",
     "category": "audio", "sku": "HP-100", "status": "active", "price": 199, "version": 3,
     "updated_at": "2026-11-01T00:00:00Z", "emb": [0.9, 0.1, 0.0, 0.1, 0.2, 0.0, 0.1, 0.0]},
    {"id": "p2", "title": "Wired studio headphones", "body": "Closed-back monitoring headphones",
     "category": "audio", "sku": "HP-200", "status": "active", "price": 99, "version": 1,
     "updated_at": "2026-10-15T00:00:00Z", "emb": [0.8, 0.2, 0.1, 0.0, 0.1, 0.1, 0.0, 0.0]},
    {"id": "p3", "title": "Bluetooth speaker", "body": "Portable wireless speaker",
     "category": "audio", "sku": "SP-300", "status": "discontinued", "price": 59, "version": 2,
     "updated_at": "2026-09-30T00:00:00Z", "emb": [0.5, 0.5, 0.1, 0.1, 0.0, 0.2, 0.0, 0.1]},
    {"id": "p4", "title": "Mechanical keyboard", "body": "Wireless keyboard with hot-swap switches",
     "category": "peripherals", "sku": "KB-400", "status": "active", "price": 129, "version": 5,
     "updated_at": "2026-11-20T00:00:00Z", "emb": [0.0, 0.1, 0.9, 0.3, 0.0, 0.0, 0.2, 0.1]},
])
q = [0.85, 0.15, 0.05, 0.05, 0.15, 0.05, 0.05, 0.0]  # query embedding
```

```ts
import { F, Kosha } from "@decover/kosha";

const kosha = new Kosha(); // KOSHA_HOST, KOSHA_API_KEY
const products = kosha.namespace("products", {
  types: { category: "keyword", sku: "keyword", status: "keyword", price: "integer", version: "integer", updated_at: "date", emb: "vector" },
});
const q = [0.85, 0.15, 0.05, 0.05, 0.15, 0.05, 0.05, 0.0];
```

Every `/v1` example is `POST $KOSHA_HOST/v1/namespaces/products/search` unless
it says otherwise, sent as:

```bash
curl -s -X POST "$KOSHA_HOST/v1/namespaces/products/search" \
  -H "Authorization: Bearer $KOSHA_API_KEY" -H "Content-Type: application/json" \
  -d @body.json
```

## BM25 full-text search

**Elasticsearch / OpenSearch**

```json
{"size": 10,
 "query": {"multi_match": {"query": "wireless headphones", "fields": ["title^2", "body"]}}}
```

**Turbopuffer**

```json
{"rank_by": ["Sum", [["Product", [2, ["title", "BM25", "wireless headphones"]]],
                     ["body", "BM25", "wireless headphones"]]],
 "top_k": 10, "include_attributes": ["title", "price"]}
```

**LanceDB**

```python
tbl.search("wireless headphones", query_type="fts").limit(10).to_list()
```

**Kosha `/v1`**

```json
{"query_text": "wireless headphones", "fields": ["title^2", "body"],
 "operator": "or", "max_results": 10, "source_includes": ["title", "price"]}
```

**Kosha Python / TypeScript**

<!-- tested -->
```python
res = products.search("wireless headphones", fields=["title^2", "body"],
                      operator="or", limit=10, select=["title", "price"])
assert res["hits"][0]["id"] == "p1"
```

```ts
const res = await products.search("wireless headphones", {
  fields: ["title^2", "body"], operator: "or", limit: 10, select: ["title", "price"],
});
```

`fields` with boosts is Elasticsearch `multi_match` `most_fields` and
Turbopuffer's `Sum` of per-attribute BM25. Phrase, fuzzy, prefix-as-you-type
and per-clause weighting (`rank_by`) are in the
[feature reference](../reference/features.md#query).

## Vector kNN search

**Elasticsearch** (8.x)

```json
{"knn": {"field": "emb", "query_vector": [0.85, 0.15, ...], "k": 10, "num_candidates": 100}}
```

**OpenSearch** (k-NN plugin)

```json
{"size": 10, "query": {"knn": {"emb": {"vector": [0.85, 0.15, ...], "k": 10}}}}
```

**Turbopuffer**

```json
{"rank_by": ["emb", "ANN", [0.85, 0.15, ...]], "top_k": 10}
```

**LanceDB**

```python
tbl.search(q, vector_column_name="emb").limit(10).to_list()
```

**Kosha `/v1`**

```json
{"query_text": "",
 "knn": {"field": "emb", "vector": [0.85, 0.15, 0.05, 0.05, 0.15, 0.05, 0.05, 0.0],
         "k": 10, "num_candidates": 100},
 "max_results": 10}
```

**Kosha Python / TypeScript**

<!-- tested -->
```python
res = products.semantic_search("emb", vector=q, k=10, num_candidates=100)
assert res["hits"][0]["id"] in ("p1", "p2")
```

```ts
const knn = await products.semanticSearch("emb", { vector: q, k: 10, numCandidates: 100 });
```

**Filtered kNN.** Elasticsearch `knn.filter`, OpenSearch `knn.<field>.filter`,
Turbopuffer `filters` next to `rank_by`, and LanceDB `.where(...)` all become
`knn.filter` (SDK `filter=`):

```json
{"query_text": "",
 "knn": {"field": "emb", "vector": [0.85, 0.15, 0.05, 0.05, 0.15, 0.05, 0.05, 0.0], "k": 10,
         "filter": {"term": {"category": "audio"}}},
 "max_results": 10}
```

<!-- tested -->
```python
res = products.semantic_search("emb", vector=q, k=10, filter=F.eq("category", "audio"))
assert {h["id"] for h in res["hits"]} <= {"p1", "p2", "p3"}
```

```ts
const filtered = await products.semanticSearch("emb", { vector: q, k: 10, filter: F.eq("category", "audio") });
```

A text query embedded by the server (`knn.query_text`, SDK `text=`) needs an
embedding model on the field's schema; see the
[quickstart](../quickstart.md#optional-semantic-search). Use
`POST /v1/namespaces/{ns}/_debug/recall` to measure ANN recall against exact
search after a migration.

## Hybrid search (BM25 + kNN, reciprocal rank fusion)

**Elasticsearch** (8.14+ retrievers)

```json
{"retriever": {"rrf": {
   "retrievers": [
     {"standard": {"query": {"match": {"title": "wireless headphones"}}}},
     {"knn": {"field": "emb", "query_vector": [0.85, 0.15, ...], "k": 50, "num_candidates": 100}}],
   "rank_window_size": 50, "rank_constant": 60}},
 "size": 10}
```

**OpenSearch** uses a search pipeline with a `score-ranker-processor`
(`combination.technique: rrf`) and a `hybrid` query of the two clauses.

**Turbopuffer** has no server-side fusion: send both queries with
`multi_query` and fuse client-side.

```json
{"queries": [{"rank_by": ["title", "BM25", "wireless headphones"], "top_k": 50},
             {"rank_by": ["emb", "ANN", [0.85, 0.15, ...]], "top_k": 50}]}
```

**LanceDB**

```python
from lancedb.rerankers import RRFReranker

(tbl.search(query_type="hybrid", vector_column_name="emb")
    .vector(q).text("wireless headphones")
    .rerank(RRFReranker(K=60)).limit(10).to_list())
```

**Kosha `/v1`**

```json
{"query_text": "wireless headphones", "operator": "or",
 "knn": {"field": "emb", "vector": [0.85, 0.15, 0.05, 0.05, 0.15, 0.05, 0.05, 0.0], "k": 50},
 "rank": {"rrf": {"rank_window_size": 50, "rank_constant": 60}},
 "max_results": 10}
```

**Kosha Python / TypeScript**

<!-- tested -->
```python
res = products.hybrid_search("wireless headphones", "emb", vector=q, k=50, limit=10, rank_constant=60)
assert res["hits"][0]["id"] == "p1" and "rank_details" in res["hits"][0]
```

```ts
const hybrid = await products.hybridSearch("wireless headphones", "emb", {
  vector: q, k: 50, limit: 10, rankConstant: 60,
});
```

Each hit carries `rank_details` (`lexical_rank`, `knn_rank`, ...). Weighted
fusion of more than two retrievers is `rank_by: {"rrf": {...}}`, see
[Weighted multi-query RRF](../reference/features.md#weighted-multi-query-rrf).

## Boolean, range, prefix and exists filters

"Category is `audio`, price between 50 and 200, SKU starts with `HP-`, not
discontinued", with no text query:

**Elasticsearch / OpenSearch**

```json
{"query": {"bool": {
   "filter": [{"term": {"category": "audio"}},
              {"range": {"price": {"gte": 50, "lte": 200}}},
              {"prefix": {"sku": "HP-"}}],
   "must_not": [{"term": {"status": "discontinued"}}]}}}
```

**Turbopuffer**

```json
{"filters": ["And", [["category", "Eq", "audio"],
                     ["price", "Gte", 50], ["price", "Lte", 200],
                     ["sku", "Glob", "HP-*"],
                     ["status", "NotEq", "discontinued"]]],
 "rank_by": ["price", "asc"], "top_k": 10}
```

**LanceDB**

```python
(tbl.search().where("category = 'audio' AND price BETWEEN 50 AND 200 "
                    "AND sku LIKE 'HP-%' AND status != 'discontinued'")
    .limit(10).to_list())
```

**Kosha `/v1`**

```json
{"query_text": "",
 "filter": {"bool": {
   "must": [{"term": {"category": "audio"}},
            {"range": {"price": {"gte": "50", "lte": "200"}}},
            {"prefix": {"sku": "HP-"}}],
   "must_not": [{"term": {"status": "discontinued"}}]}},
 "max_results": 10}
```

**Kosha Python / TypeScript**

<!-- tested -->
```python
in_stock_headphones = F.all_of(
    F.eq("category", "audio"),
    F.range_("price", gte=50, lte=200),
    F.prefix("sku", "HP-"),
    F.not_(F.eq("status", "discontinued")),
)
res = products.search(filter=in_stock_headphones, limit=10)
assert {h["id"] for h in res["hits"]} == {"p1", "p2"}
```

```ts
const inStockHeadphones = F.allOf(
  F.eq("category", "audio"),
  F.range("price", { gte: 50, lte: 200 }),
  F.prefix("sku", "HP-"),
  F.not(F.eq("status", "discontinued")),
);
const filteredRes = await products.search("", { filter: inStockHeadphones, limit: 10 });
```

| Elasticsearch / OpenSearch | Turbopuffer | LanceDB SQL | Kosha filter | Python `F` | TypeScript `F` |
| --- | --- | --- | --- | --- | --- |
| `term` | `Eq` | `=` | `{"term": {f: v}}` | `F.eq` | `F.eq` |
| `terms` | `In` | `IN (...)` | `{"terms": {f: [..]}}` | `F.any_of` | `F.anyOf` |
| `range` | `Lt` / `Lte` / `Gt` / `Gte` | `<`, `BETWEEN` | `{"range": {f: {"gte": ..}}}` | `F.range_` | `F.range` |
| `prefix` | `Glob` `"abc*"` | `LIKE 'abc%'` | `{"prefix": {f: v}}` | `F.prefix` | `F.prefix` |
| `wildcard` / glob | `Glob`, `IGlob` | `LIKE` | `{"glob": {f: pattern}}` | hand-written | hand-written |
| `regexp` | `Regex` | `regexp_match` | `{"regex": {f: pattern}}` | hand-written | hand-written |
| `exists` | `NotEq null` | `IS NOT NULL` | `{"exists": {"field": f}}` | `F.exists` | `F.exists` |
| `bool.must_not: exists` | `Eq null` | `IS NULL` | `{"bool": {"must_not": [{"exists": ..}]}}` | `F.missing` | `F.missing` |
| `bool.filter` / `must` | `And` | `AND` | `{"bool": {"must": [..]}}` | `F.all_of` | `F.allOf` |
| `bool.should` | `Or` | `OR` | `{"bool": {"should": [..], "minimum_should_match": 1}}` | `F.either` | `F.either` |
| `bool.must_not` | `Not` | `NOT` | `{"bool": {"must_not": [..]}}` | `F.not_` | `F.not` |
| `ids` | `["id", "In", [..]]` | `id IN (...)` | `{"ids": {"values": [..]}}` | hand-written | hand-written |
| `geo_distance` | n/a | n/a | `{"geo_distance": {...}}` | `F.geo_distance` | `F.geoDistance` |

Hand-written clauses work anywhere a built filter does (`filter={"glob": {"sku": "HP-*"}}`).
The complete list, including token and nested filters, is under
[Filters](../reference/features.md#query).

## Aggregations and counts

"Documents per category with the average price":

**Elasticsearch / OpenSearch**

```json
{"size": 0,
 "aggs": {"by_category": {"terms": {"field": "category", "size": 10},
                          "aggs": {"avg_price": {"avg": {"field": "price"}}}}}}
```

**Turbopuffer** (counts only)

```json
{"aggregate_by": {"count": ["Count"]}, "group_by": ["category"]}
```

**LanceDB** has no server-side aggregation; read the columns and group in
pandas or DuckDB:

```python
tbl.to_pandas(columns=["category", "price"]).groupby("category")["price"].agg(["count", "mean"])
```

**Kosha `/v1`**

```json
{"query_text": "", "filter": {"match_all": {}}, "max_results": 0,
 "aggs": {"by_category": {"terms": {"field": "category", "size": 10},
                          "aggs": {"avg_price": {"avg": {"field": "price"}}}}}}
```

**Kosha Python / TypeScript**

<!-- tested -->
```python
res = products.aggregate({"by_category": F.terms("category", size=10, avg_price=F.metric("avg", "price"))})
buckets = {b["key"]: b for b in res["aggregations"]["by_category"]["buckets"]}
assert buckets["audio"]["doc_count"] == 3
assert products.count(F.eq("category", "audio"))["count"] == 3
```

```ts
const aggs = await products.aggregate({
  by_category: F.terms("category", 10, { avg_price: F.metric("avg", "price") }),
});
const audio = await products.count(F.eq("category", "audio"));
```

Kosha answers in Elasticsearch's response shape (`aggregations.by_category.buckets[].key`,
`doc_count`, `avg_price.value`). Supported: `terms`, `composite`, `histogram`,
`date_histogram`, `min` / `max` / `sum` / `avg` / `value_count` / `cardinality`,
`percentiles`; bucket aggregations take only metric sub-aggregations. Details
and limits: [Aggregations](../reference/features.md#aggregations).

## Pagination

**Offset paging** (shallow pages):

| Elasticsearch / OpenSearch | Turbopuffer | LanceDB | Kosha `/v1` | Python | TypeScript |
| --- | --- | --- | --- | --- | --- |
| `from` / `size` | none (use a cursor) | `.offset(n).limit(m)` | `from` / `max_results` | `offset=` / `limit=` | `offset` / `limit` |

**Cursor paging** for deep pages and exports. Elasticsearch / OpenSearch:

```json
{"size": 2, "query": {"term": {"category": "audio"}},
 "sort": [{"price": "asc"}, {"_id": "asc"}],
 "search_after": [99, "p2"]}
```

Turbopuffer pages by attribute order and a filter on the last value:

```json
{"rank_by": ["id", "asc"], "filters": ["id", "Gt", "p2"], "top_k": 2}
```

Kosha takes Elasticsearch's `sort` + `search_after`, with the previous page's
last sort values sent as strings:

```json
{"query_text": "", "filter": {"term": {"category": "audio"}},
 "sort": [{"price": {"order": "asc"}}, {"_id": {"order": "asc"}}],
 "max_results": 2, "search_after": ["99", "p2"]}
```

The SDKs page for you with a stable cursor:

<!-- tested -->
```python
page_2 = products.search(filter=F.eq("category", "audio"), sort=["price", "_id"], limit=2, offset=2)
assert [h["id"] for h in page_2["hits"]] == ["p1"]
every_audio_id = [hit["id"] for hit in products.iterate(filter=F.eq("category", "audio"), page_size=500)]
assert sorted(every_audio_id) == ["p1", "p2", "p3"]
```

```ts
const page2 = await products.search("", { filter: F.eq("category", "audio"), sort: ["price", "_id"], limit: 2, offset: 2 });
const everyAudioId: string[] = [];
for await (const hit of products.iterate("", { filter: F.eq("category", "audio"), pageSize: 500 })) everyAudioId.push(hit.id);
```

Cursor paging is refused for kNN and hybrid queries (their result set is the
fused top `k` window); page those with `from` / `max_results` inside the
window.

## Conditional upserts and version-checked deletes

"Write only if the incoming `version` is newer" (external versioning) and
"create only if absent":

**Elasticsearch / OpenSearch**

```text
PUT /products/_doc/p1?version=4&version_type=external   {"title": "...", "version": 4}
PUT /products/_create/p9                                 {"title": "..."}
```

**Turbopuffer**

```json
{"upsert_rows": [{"id": "p1", "title": "...", "version": 4}],
 "upsert_condition": ["version", "Lt", ["$ref_new", "version"]]}
```

**LanceDB**

```python
(tbl.merge_insert("id")
    .when_matched_update_all(where="target.version < source.version")
    .when_not_matched_insert_all()
    .execute(rows))
```

**Kosha `/v1`** (`POST /v1/namespaces/products/documents`)

```json
{"documents": [{"id": "p1", "fields": [
   {"name": "title", "field_type": "Text", "value": "Wireless noise cancelling headphones (2027)"},
   {"name": "version", "field_type": "Integer", "value": "4"}]}],
 "condition": {"field": "version", "op": "lt", "ref": "new"}}
```

`{"condition": {"not_exists": true}}` is create-only. The response lists
`results: [{"id", "status": "applied" | "skipped" | "unchanged"}]`; skipped
documents are not errors.

**Kosha Python / TypeScript**

<!-- tested -->
```python
newer = {"field": "version", "op": "lt", "ref": "new"}
r = products.upsert([{"id": "p1", "title": "Wireless noise cancelling headphones (2027)", "category": "audio",
                      "sku": "HP-100", "status": "active", "price": 219, "version": 4}], condition=newer)
assert r["results"][0]["status"] == "applied"
r = products.upsert([{"id": "p1", "title": "stale replay", "version": 2}], condition=newer)
assert r["results"][0]["status"] == "skipped"
r = products.upsert([{"id": "p2", "title": "duplicate create"}], condition={"not_exists": True})
assert r["results"][0]["status"] == "skipped"

# Version-checked delete: removes p4 only if the stored version is older than 6,
# and leaves a tombstone so a late upsert of version <= 6 cannot resurrect it.
r = products.delete(["p4"], versions={"p4": 6}, condition=newer)
assert r["results"][0]["status"] == "applied"
```

```ts
import { encodeDocument } from "@decover/kosha";

// The TypeScript facade's upsert has no condition option; send the native body.
const conditional = await kosha.request("POST", "/v1/namespaces/products/documents", {
  documents: [encodeDocument({ id: "p1", title: "Wireless noise cancelling headphones (2027)", version: 4 }, { version: "Integer" })],
  condition: { field: "version", op: "lt", ref: "new" },
});
```

The `/v1` version-checked delete is
`POST /v1/namespaces/products/delete` with
`{"ids": ["p4"], "versions": {"p4": 6}, "condition": {"field": "version", "op": "lt", "ref": "new"}}`.
Semantics, tombstone lifetime and ordering guarantees:
[Conditional writes](../reference/features.md#query) and
[guarantees](../guarantees.md#conditional-writes-version-checked-deletes-and-tombstones).

<!-- tested -->
```python
products.drop()
```
