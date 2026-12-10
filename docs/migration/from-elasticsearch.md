# Migrating from Elasticsearch or OpenSearch

This guide moves an Elasticsearch 7/8 or OpenSearch 2/3 index into Kosha and
switches an application over to it.

Kosha provides three ways to work with OpenSearch/Elasticsearch workloads:

- **`kosha migrate`** (`crates/kosha-cli` / `crates/kosha-migrate`): the
  turnkey CLI for pre-flight query-log analysis (`kosha migrate analyze-queries`)
  and fast, resumable index migration (`kosha migrate --from elasticsearch|opensearch`)
  with PIT + `search_after` (falling back to sliced `scroll`), full mapping
  translation, checkpoint/resume, incremental delta catch-up, and optional
  ID-diff delete reconciliation.
- **Server-side OpenSearch compatibility routes in `kosha-server`**: Kosha
  serves OpenSearch-compatible HTTP endpoints under both `/opensearch/...` and
  root-level paths (`/_search`, `/_count`, `/_msearch`, `/_bulk`, `/_doc`,
  `/_create`, `/_update`, `/_mget`, `/_refresh`, `/_flush`, `/_mapping`,
  `/_settings`, `/_open`, `/_close`, `/_update_by_query`, `/_delete_by_query`,
  `/_tasks/{id}`, `/_search/scroll`, `/_search/point_in_time`, and
  `/_cluster/health`). Stock `opensearch-py`, Elasticsearch HTTP clients, and
  log shippers (Fluent Bit, Logstash, Vector) can point directly at Kosha.
- **[`kosha-client`](../../clients/python)** (Python): translates OpenSearch /
  Elasticsearch request bodies into Kosha's native `/v1` API client-side if you
  prefer talking only to `/v1`. The TypeScript and Go SDKs target native `/v1`
  directly (or you can use any language's standard OpenSearch client against
  `kosha-server`'s OpenSearch routes).

The [compatibility matrix](../compat/opensearch.md) lists which query clauses,
filters, aggregations, sort options, body keys, and index APIs are supported,
partially supported, or rejected with HTTP 400 `unsupported by Kosha: ...`.

## 1. Analyze your query log up front

Before moving data, capture a sample of `_search` request bodies (from slow
logs, proxy logs, or application logs) as JSONL and run the compatibility
analyzer:

```bash
kosha migrate analyze-queries --from elasticsearch --input queries.jsonl
# Machine-readable JSON report:
kosha --json migrate analyze-queries --from elasticsearch --input queries.jsonl
```

The analyzer evaluates every request against `crates/kosha-opensearch` and the
compatibility rules in `docs/compat/opensearch.json`, grouping traffic by query
shape and reporting `% fully supported`, `% partial`, and `% unsupported` with
concrete rewrite hints.

Common partial behaviors to review before cutover (see the
[compatibility matrix](../compat/opensearch.md) for the full list):

- `multi_match` scores `best_fields` and `cross_fields` as `most_fields` (field boosts are preserved).
- `post_filter` also narrows aggregations.
- `min_score` drops hits below the threshold from the returned page.
- `query_string` / `simple_query_string` and nested bucket sub-aggregations are
  supported on `kosha-server`'s `/opensearch` routes (while `kosha-client`
  rejects them client-side).

## 2. Dry run and inspect schema mapping

Point `kosha migrate` at your source cluster and inspect the translated Kosha
schema, analyzer chains, and compatibility warnings without writing anything:

```bash
kosha migrate \
  --from elasticsearch \
  --uri https://es.example.com:9200 \
  --index products \
  --namespace products \
  --es-api-key "$ELASTICSEARCH_API_KEY" \
  --dry-run \
  --emit-schema products-schema.json
```

For OpenSearch clusters, pass `--from opensearch` (which probes OpenSearch's
`/_search/point_in_time` endpoint before Elasticsearch's `/_pit`).

### Authentication options

| Auth mode | CLI flags / environment variables |
| --- | --- |
| HTTP Basic | `--es-user` / `--es-password` (`ELASTICSEARCH_USER` / `ELASTICSEARCH_PASSWORD`), or URL userinfo `https://user:pass@host:9200` |
| Elasticsearch API key | `--es-api-key` (`ELASTICSEARCH_API_KEY`, raw `id:api_key` or pre-encoded base64) |
| Bearer token | `--es-bearer-token` (`ELASTICSEARCH_BEARER_TOKEN`) |
| AWS SigV4 (Amazon OpenSearch Service / Serverless) | `--aws-sigv4 --aws-region us-east-1 [--aws-service es\|aoss]` with `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and optional `AWS_SESSION_TOKEN` |

### Mapping translation

`kosha migrate` reads `GET /{index}/_mapping` and `GET /{index}/_settings` and
translates them into a Kosha `NamespaceSchema`:

| Elasticsearch / OpenSearch type | Kosha field type |
| --- | --- |
| `text`, `match_only_text` | `Text` — built-in (`standard`, `whitespace`, `keyword`, `english`, `simple`, `stop`, and language analyzers) and custom tokenizer/filter chains (`standard`, `whitespace`, `keyword`, `path_hierarchy`, `edge_ngram`, `lowercase`, `asciifolding`, `stop`, stemming) are preserved; unsupported analyzers warn and fall back to default analysis. `fields.<subname>` of type `keyword` (e.g. `fields.keyword`) are preserved as `<name>.keyword`. |
| `keyword`, `constant_keyword`, `wildcard`, `ip`, `version` | `Keyword` |
| `long`, `integer`, `short`, `byte`, `unsigned_long` | `Integer` |
| `double`, `float`, `half_float`, `scaled_float` | `Float` |
| `date`, `date_nanos` | `Date` (epoch milliseconds/nanoseconds/seconds become RFC 3339 UTC strings) |
| `boolean` | `Boolean` |
| `dense_vector`, `knn_vector` | `Vector` (captures `dims`/`dimension`; warns when similarity/`space_type` is non-cosine) |
| `geo_point` | `GeoPoint` (handles `{"lat", "lon"}`, `[lon, lat]`, and `"lat,lon"`) |
| `object`, `nested` | Configurable via `--es-object-mode`: `flatten` (default: flattens `object` properties with dot-notation, stores `nested` as JSON `Keyword`), `flatten-all` (flattens both `object` and `nested`), or `json-keyword` |

## 3. Copy a sample into a scratch namespace

```bash
kosha migrate \
  --from elasticsearch \
  --uri https://es.example.com:9200 \
  --index products \
  --namespace products-smoke \
  --es-api-key "$ELASTICSEARCH_API_KEY" \
  --limit 100
```

Run representative queries against `products-smoke` (via `kosha search` or
`/opensearch/products-smoke/_search`) to verify field types and search parity,
then delete the scratch namespace when satisfied.

## 4. Full resumable backfill

```bash
kosha migrate \
  --from elasticsearch \
  --uri https://es.example.com:9200 \
  --index products \
  --namespace products \
  --es-api-key "$ELASTICSEARCH_API_KEY" \
  --workers 4 \
  --batch-size 250 \
  --checkpoint-file ./products.ckpt.json \
  --dlq ./products.dlq.jsonl
```

- **PIT + `search_after` with scroll fallback:** By default (`--es-read-mode auto`),
  each worker slice opens a Point-in-Time cursor (`_pit` or `_search/point_in_time`)
  and paginates with `search_after`. If the cluster does not support PIT, it
  automatically falls back to sliced `_search?scroll=...`. Force either mode
  with `--es-read-mode pit` or `--es-read-mode scroll`.
- **Resume after interruption:** Re-run with `--resume` and the same
  `--checkpoint-file`; completed slices are skipped and partial slices resume
  from their last flushed offset.
- **Dead-letter queue:** Pass `--dlq <path>` to record malformed documents
  without aborting the backfill (exit code `2` signals partial success with DLQ
  records).
- **Count verification:** After flushing, `kosha migrate` compares Kosha's
  namespace document count against the number of documents written (skip with
  `--no-verify` or relax with `--allow-extra`).

## 5. Incremental delta catch-up & delete reconciliation

For low-downtime cutovers, run an incremental delta pass after the initial
backfill using a monotonic timestamp field, and optionally reconcile documents
deleted in Elasticsearch since the backfill started:

```bash
kosha migrate \
  --from elasticsearch \
  --uri https://es.example.com:9200 \
  --index products \
  --namespace products \
  --es-api-key "$ELASTICSEARCH_API_KEY" \
  --since-field updated_at \
  --since 2026-12-09T00:00:00Z \
  --reconcile-deletes
```

- `--since-field` + `--since` filters the source scan to
  `{"range": {"<field>": {"gte": "<since>"}}}` and upserts changed documents.
- `--reconcile-deletes` scans all live `_id`s from Elasticsearch (`_source: false`),
  diffs them against Kosha's document IDs, and deletes stale IDs from Kosha in
  batches.

## 6. Verify search parity

Compare results for real queries against both clusters (using stock
`opensearch-py` against Kosha's server-side `/opensearch` routes, or
`kosha-client`):

```python
from opensearchpy import OpenSearch

es = OpenSearch("https://es.example.com:9200")
kosha = OpenSearch(
    "https://kosha.example.com/opensearch",
    headers={"Authorization": "Bearer sk-..."},
)

body = {
    "query": {
        "bool": {
            "must": [{"match": {"name": "lamp"}}],
            "filter": [{"term": {"sku": "LMP-1"}}],
        }
    }
}
es_ids = [h["_id"] for h in es.search(index="products", body=body)["hits"]["hits"]]
kosha_ids = [h["_id"] for h in kosha.search(index="products", body=body)["hits"]["hits"]]
print(es_ids, kosha_ids)
```

Expect the same matching documents for supported constructs. Rankings are close
but not identical: both engines use BM25 (`k1=1.2`, `b=0.75`), while Kosha
computes corpus statistics across the whole namespace (see
[Analyzers](../reference/features.md#analyzers)).

## 7. Switch the application

### Option A: Keep stock `opensearch-py` / Elasticsearch HTTP clients (server-side routes)

Point your existing OpenSearch/Elasticsearch client at Kosha's `/opensearch`
prefix (or root URL) with your Kosha API key in `Authorization: Bearer <key>`
(or `X-Api-Key: <key>`):

```python
from opensearchpy import OpenSearch

client = OpenSearch(
    hosts=["https://kosha.example.com/opensearch"],
    headers={"Authorization": "Bearer sk-..."},
)
```

Server-side routes support `_search`, `_count`, `_msearch`, `_bulk`, `_doc`,
`_create`, `_update`, `_mget`, `_refresh`, `_flush`, `_mapping`, `_settings`,
`_update_by_query`, `_delete_by_query`, `_search/scroll`, `_search/point_in_time`,
and `_cluster/health` (including `query_string` / `simple_query_string` and
nested bucket aggregations).

### Option B: Drop-in Python `kosha-client`

```bash
pip install kosha-client
```

```python
from kosha_client import KoshaClient as OpenSearch

client = OpenSearch(hosts="https://kosha.example.com", api_key="sk-...")
```

`opensearch_dsl` (`Search`, `Q`, `Document.save`) and `opensearchpy.helpers.bulk`
work on top of both options. A few behaviors to keep in mind:

- **Visibility:** With the server's default `strong` consistency a write is
  searchable as soon as the call returns. `refresh=True` or `refresh="wait_for"`
  also flushes.
- **Index settings:** Shard/replica/refresh settings have no Kosha equivalent.
  `indices.put_settings` (with `analysis`) and `indices.put_mapping` warn and
  return `acknowledged: false` (or raise under `KOSHA_COMPAT_STRICT=1`); set the
  schema when creating the namespace.
- **Scroll & PIT:** Both `_search/scroll` and `_search/point_in_time` are
  supported on `kosha-server` (stateless cursor tokens with keep-alive up to
  1d); for new code, `search_after` is preferred.

## Lightweight Python script & self-hosted bulk backfills

- For environments without the `kosha` binary,
  [`scripts/copy_es_to_kosha.py`](../../scripts/copy_es_to_kosha.py) provides a
  stdlib-only scrolled HTTP copy script (Python 3.9+, optional `boto3` for SigV4):

```bash
python3 scripts/copy_es_to_kosha.py --index products --dry-run
python3 scripts/copy_es_to_kosha.py --index products --create-schema-from-mapping --workers 4
python3 scripts/copy_es_to_kosha.py --pattern 'logs-*' --create-schema-from-mapping
```

- For 10M+ document backfills on self-hosted clusters, operators can build
  segments offline with `kosha-build-segments` + `kosha import` (or
  `kosha-server migrate` — see [k8s/README.md](../../k8s/README.md)) to bypass
  HTTP write overhead and S3-WAL segment sprawl.
