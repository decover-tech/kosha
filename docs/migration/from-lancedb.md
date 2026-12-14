# Migrating from LanceDB to Kosha

This guide migrates LanceDB tables (local embedded directories, S3/MinIO or GCS object-store `.lance` tables, or LanceDB Cloud) into Kosha without running a LanceDB server.

It covers:
- **Online migration** via `kosha migrate --from lancedb` (parallel fragment streaming, checkpoint/resume, DLQ, and version-diff incremental sync).
- **Offline bulk backfill** via `kosha-build-segments --input-format lancedb` for 100M+ vector datasets directly from object storage.
- **Schema mapping, query translation, and zero-downtime cutover.**

## 1. Schema mapping

`kosha migrate --from lancedb` reads each table's Lance manifest (`_versions/<V>.manifest`), index metadata (`IndexSection`), and Arrow schema, mapping columns to Kosha field types:

| LanceDB / Arrow type | Kosha field type | Notes |
| --- | --- | --- |
| `FixedSizeList<Float32 \| Float16 \| Float64>` | `Vector` | Preserves vector dimension in `schema.vector_dims` and reads distance metric from Lance vector index metadata (or `--metric` override). |
| `List<Float32 \| Float16 \| Float64>` | `Vector` | Variable-length float list; ensure uniform dimensions across rows. |
| `Utf8` / `LargeUtf8` / `Utf8View` | `Text` or `Keyword` | When Lance FTS/inverted index metadata is present, FTS-indexed columns map to `Text` and non-FTS string columns map to `Keyword`. Otherwise defaults to `Text`; override with `--keyword-field col1,col2`. |
| `Int8..Int64`, `UInt8..UInt64` | `Integer` | 64-bit signed integer filter/sort column. |
| `Float16`, `Float32`, `Float64`, `Decimal*` | `Float` | 64-bit floating-point filter/sort column. |
| `Boolean` | `Boolean` | Exact boolean filter column. |
| `Date32`, `Date64`, `Timestamp(*)` | `Date` | Normalized to RFC-3339 UTC strings. |
| `List<Utf8>` / `List<Int*>` / `List<Boolean>` | Multi-valued `Keyword` / `Integer` / `Boolean` | Each non-null list element becomes a value on the same Kosha field; `term` filters match any element. |
| `Struct<...>` | Flattened dotted fields or JSON `Keyword` | Default `--struct-mode flatten` recursively flattens nested structs to dotted names (`meta.author`, `meta.stats.views`). Use `--struct-mode json` to store as a single JSON-encoded `Keyword` field. |
| Document ID | `DocumentId` | Uses `--id-column <col>` (default `id`) when present; falls back to `_rowid` column or deterministic Lance 64-bit `_rowid = (fragment_id << 32) \| row_offset`. |

### Distance metrics

- **Cosine (`cosine`)**: default in Kosha's vector index.
- **Dot product (`dot`)**: unit-normalize vectors so cosine similarity preserves dot-product ranking.
- **Euclidean (`l2`)**: Kosha supports exact squared-Euclidean rescoring at query time with `"scoring": "euclidean_squared"` on the `knn` clause.

## 2. Dry run and schema inspection

Inspect a local or object-store LanceDB database without writing to Kosha:

```bash
# Single table inside a LanceDB directory
kosha migrate --from lancedb \
  --uri ./my.lancedb \
  --table articles \
  --namespace articles \
  --dry-run \
  --emit-schema ./articles-schema.json

# Point directly at a .lance table directory
kosha migrate --from lancedb \
  --uri ./my.lancedb/articles.lance \
  --namespace articles \
  --dry-run

# Inspect every table in a multi-table database
kosha migrate --from lancedb \
  --uri ./my.lancedb \
  --all-tables \
  --dry-run
```

Review the emitted schema JSON (and any warnings for non-cosine vector metrics or missing ID columns). You can edit the JSON and pass `--schema ./articles-schema.json` on the real run to pin custom analyzers or field types.

## 3. Online migration (`kosha migrate --from lancedb`)

Configure Kosha connection environment variables (or pass `--host` / `--api-key`):

```bash
export KOSHA_HOST=https://kosha.example.com
export KOSHA_API_KEY=sk-...
```

### Local LanceDB directory

```bash
# Migrate one table with checkpointing and a dead-letter queue
kosha migrate --from lancedb \
  --uri ./my.lancedb \
  --table articles \
  --namespace articles \
  --id-column doc_id \
  --keyword-field category,status \
  --workers 8 \
  --checkpoint-file ./articles.ckpt.json \
  --dlq ./articles.dlq.jsonl

# Resume after an interruption
kosha migrate --from lancedb \
  --uri ./my.lancedb \
  --table articles \
  --namespace articles \
  --id-column doc_id \
  --checkpoint-file ./articles.ckpt.json \
  --resume
```

### Multi-table migration

```bash
# Migrate all *.lance tables (each table maps to a namespace of the same name)
kosha migrate --from lancedb \
  --uri ./my.lancedb \
  --all-tables \
  --checkpoint-file ./lancedb.ckpt.json

# Migrate specific tables with a namespace prefix (<prefix>-<table>)
kosha migrate --from lancedb \
  --uri ./my.lancedb \
  --table articles,products \
  --namespace prod \
  --workers 8
```

When migrating multiple tables, `--checkpoint-file`, `--emit-schema`, and `--dlq` automatically create per-table files (`lancedb.articles.ckpt.json`, `lancedb.products.ckpt.json`).

### S3, MinIO, GCS, and LanceDB Cloud

```bash
# Amazon S3 (uses standard AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_REGION)
kosha migrate --from lancedb \
  --uri s3://my-bucket/datasets/my.lancedb \
  --table articles \
  --namespace articles \
  --workers 8

# S3-compatible MinIO
AWS_ENDPOINT_URL=http://localhost:9000 \
AWS_ACCESS_KEY_ID=minioadmin \
AWS_SECRET_ACCESS_KEY=minioadmin \
AWS_REGION=us-east-1 \
kosha migrate --from lancedb \
  --uri s3://lancedb-bucket/my.lancedb \
  --all-tables

# Google Cloud Storage (uses GOOGLE_APPLICATION_CREDENTIALS)
kosha migrate --from lancedb \
  --uri gs://my-gcs-bucket/my.lancedb \
  --table articles \
  --namespace articles

# LanceDB Cloud (uses LANCEDB_API_KEY and optional LANCEDB_REGION / LANCEDB_HOST_OVERRIDE)
LANCEDB_API_KEY=sk_... \
kosha migrate --from lancedb \
  --uri db://my-cloud-db \
  --table articles \
  --namespace articles
```

## 4. Incremental sync with Lance dataset versions

For zero-downtime cutovers on live tables, copy an initial snapshot at version `V1`, then stream only fragments/rows added or updated between `V1` and `V2`:

```bash
# Step 1: Initial snapshot at version 12
kosha migrate --from lancedb \
  --uri s3://my-bucket/my.lancedb \
  --table articles \
  --namespace articles \
  --to-version 12 \
  --checkpoint-file ./articles-v12.ckpt.json

# Step 2: Delta sync of rows added/updated in versions 13..15
kosha migrate --from lancedb \
  --uri s3://my-bucket/my.lancedb \
  --table articles \
  --namespace articles \
  --from-version 12 \
  --to-version 15 \
  --allow-extra
```

Notes on version-diff sync:
- Unchanged fragments between `--from-version` and `--to-version` are skipped completely.
- Rows deleted in `_deletions/*.arrow` are omitted from the stream. If rows were deleted between `V1` and `V2`, `kosha migrate` emits a warning so you can delete those IDs in Kosha if needed (incremental sync upserts newly added/updated rows).

## 5. Offline fast path for 100M+ vectors (`kosha-build-segments`)

For very large tables, build immutable Kosha segments offline in parallel and attach them to S3 without going through the HTTP write path:

```bash
# 1. Build segments directly from a local or S3 LanceDB table
kosha-build-segments \
  --input-format lancedb \
  --input-uri s3://my-bucket/my.lancedb \
  --table articles \
  --namespace articles \
  --id-column doc_id \
  --keyword-field category \
  --out-dir /mnt/nvme/kosha-segments \
  --emit-schema /mnt/nvme/articles-schema.json \
  --docs-per-segment 50000 \
  --threads 16

# 2. Upload built segments to Kosha's S3 bucket
aws s3 sync /mnt/nvme/kosha-segments/articles/ s3://<kosha-bucket>/segments/articles/

# 3. Attach the namespace in Kosha
curl -X POST "$KOSHA_HOST/v1/admin/import-namespace" \
  -H "Authorization: Bearer $KOSHA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"namespace": "articles"}'
```

## 6. Query translation cheat sheet

### Vector kNN search

**LanceDB (Python):**
```python
results = tbl.search(query_vec, vector_column_name="embedding").limit(10).to_list()
```

**Kosha HTTP (`POST /v1/namespaces/articles/search`):**
```json
{
  "query_text": "",
  "knn": {
    "field": "embedding",
    "vector": [0.12, -0.34, 0.56],
    "k": 10
  },
  "max_results": 10
}
```

**Kosha Python SDK (`kosha-client`):**
```python
from kosha_client import KoshaClient

client = KoshaClient(host="https://kosha.example.com", api_key="sk-...")
res = client.search(
    namespace="articles",
    knn={"field": "embedding", "vector": query_vec, "k": 10},
    max_results=10,
)
```

**Kosha TypeScript SDK:**
```ts
const res = await ns.search("", {
  knn: { field: "embedding", vector: queryVec, k: 10 },
  limit: 10,
});
```

### Filtered vector search (`where(...)`)

**LanceDB (Python):**
```python
results = (
    tbl.search(query_vec)
    .where("category = 'books' AND price >= 10 AND price <= 50", prefilter=True)
    .limit(10)
    .to_list()
)
```

**Kosha HTTP (`POST /v1/namespaces/articles/search`):**
```json
{
  "query_text": "",
  "knn": {
    "field": "embedding",
    "vector": [0.12, -0.34, 0.56],
    "k": 10
  },
  "filters": [
    { "field": "category", "op": "eq", "value": "books" },
    { "field": "price", "op": "gte", "value": "10" },
    { "field": "price", "op": "lte", "value": "50" }
  ],
  "max_results": 10
}
```

Kosha evaluates structured `filters` as pre-filters against columnar filter indexes before/during vector scoring.

### L2 (Euclidean) distance search

**LanceDB (Python):**
```python
results = tbl.search(query_vec).metric("l2").limit(10).to_list()
```

**Kosha HTTP (`POST /v1/namespaces/articles/search`):**
```json
{
  "query_text": "",
  "knn": {
    "field": "embedding",
    "vector": [0.12, -0.34, 0.56],
    "k": 10,
    "scoring": "euclidean_squared"
  },
  "max_results": 10
}
```

### Full-text search (BM25)

**LanceDB (Python):**
```python
results = tbl.search("distributed search engine", query_type="fts").limit(10).to_list()
```

**Kosha HTTP (`POST /v1/namespaces/articles/search`):**
```json
{
  "query_text": "distributed search engine",
  "max_results": 10
}
```

### Hybrid search + RRF reranking

**LanceDB (Python):**
```python
from lancedb.rerankers import RRFReranker

results = (
    tbl.search(query_type="hybrid")
    .vector(query_vec)
    .text("distributed search engine")
    .rerank(RRFReranker(K=60))
    .limit(10)
    .to_list()
)
```

**Kosha HTTP (`POST /v1/namespaces/articles/search`):**
```json
{
  "query_text": "distributed search engine",
  "knn": {
    "field": "embedding",
    "vector": [0.12, -0.34, 0.56],
    "k": 50
  },
  "rank": {
    "rrf": {
      "rank_window_size": 100,
      "rank_constant": 60
    }
  },
  "max_results": 10
}
```

## 7. Verification and cutover steps

1. **Count check**: `kosha migrate` automatically flushes the namespace and verifies Kosha's document count against the migrated row count (unless `--no-verify` is passed). For incremental runs, pass `--allow-extra`.
2. **Recall & filter shadow check**: Run a representative sample of production vector, filtered, FTS, and hybrid queries against both LanceDB and Kosha, checking top-k overlap and filter counts.
3. **Dual-write or version-diff catch-up**:
   - Either enable dual-writes to Kosha before starting the final delta sync, or pause writes briefly, record the final Lance version `V_final`, and run `kosha migrate --from lancedb --from-version V1 --to-version V_final --allow-extra`.
4. **Cut over reads**: Switch application search traffic to Kosha, monitor p50/p99 latency and error rates, and retire the LanceDB tables once retention windows pass.
