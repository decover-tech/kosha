# Migrating to Kosha

Start here to move a search or vector workload from another engine into Kosha
with no read downtime. Every path uses the same tools:

- `kosha migrate --from <source>`: inspects the source, maps its schema, and
  copies documents through the `/v1` write API with checkpoint/resume, a
  dead-letter file, retries, and a post-copy count check.
- `kosha migrate analyze-queries`: scores a captured Elasticsearch/OpenSearch
  query log against Kosha's compatibility matrix before you move any data.
- `kosha migrate verify`: the parity and recall gate (counts and schema,
  sampled document fidelity, query replay with overlap, NDCG and kNN recall).
- `kosha-build-segments` + `kosha import`: the offline fast path that builds
  segments outside the server for very large backfills.
- `DualWriter` / `ShadowReader` in the Python and TypeScript SDKs: dual writes
  and shadow reads during the cutover window.

## Pick your source

| Source | Connector | Delta catch-up | Offline fast path | Client during and after cutover | Guide |
| --- | --- | --- | --- | --- | --- |
| Elasticsearch / OpenSearch | `--from elasticsearch` / `--from opensearch` (PIT or sliced scroll; Basic, API key, bearer, AWS SigV4) | `--since-field` + `--since`, then `--reconcile-deletes` | Export to Parquet, then `kosha-build-segments` | Stock `opensearch-py` / ES HTTP clients against Kosha's [OpenSearch-compatible routes](../compat/opensearch.md), or move to `kosha-client` / `@decover/kosha` | [from-elasticsearch.md](from-elasticsearch.md) |
| Turbopuffer | `--from turbopuffer` (single or many namespaces, `--partitions`) | `--since-field` + `--since-value` | Not built in; use HTTP | Drop-in adapters `kosha_client.compat.turbopuffer` and `@decover/kosha/compat/turbopuffer` | [from-turbopuffer.md](from-turbopuffer.md) |
| LanceDB | `--from lancedb` (local, S3, GCS, LanceDB Cloud; `--all-tables`) | `--from-version` / `--to-version` (version diff, includes deletions) | `kosha-build-segments --input-format lancedb` | Native SDK; query translations in the guide and the [cheat sheet](query-cheat-sheet.md) | [from-lancedb.md](from-lancedb.md) |
| Parquet, Arrow IPC, JSONL, CSV (any engine's export) | `--from parquet\|arrow\|jsonl\|csv` (local, glob, `s3://`, `gs://`) | Re-run on the new export files (same ids overwrite) | `kosha-build-segments --input-format parquet\|arrow\|jsonl\|csv` | Native SDK | [from-files.md](from-files.md) |
| Qdrant | `--from qdrant` (scroll API) | Not built in; dual-write | Export to Parquet | Native SDK | [from-qdrant.md](from-qdrant.md) |
| Pinecone | `--from pinecone` (online list/fetch, or an S3/Parquet export for 1M+ vectors) | Not built in; dual-write | Pinecone Parquet export via `--uri s3://...` | Native SDK | [from-pinecone.md](from-pinecone.md) |
| Weaviate | `--from weaviate` (cursor API, multi-tenant classes) | Not built in; dual-write | Export to Parquet | Native SDK | [from-weaviate.md](from-weaviate.md) |
| Meilisearch | `--from meilisearch` (synonyms become a Kosha synonym set) | Not built in; dual-write | Export to JSONL | Native SDK | [from-meilisearch.md](from-meilisearch.md) |
| Typesense | `--from typesense` (synonyms become a Kosha synonym set) | Not built in; dual-write | Export to JSONL | Native SDK | [from-typesense.md](from-typesense.md) |

`kosha migrate verify` reads Elasticsearch, OpenSearch, Turbopuffer, LanceDB,
Parquet, Arrow, JSONL and CSV directly. For Qdrant, Pinecone, Weaviate,
Meilisearch and Typesense, the copy itself checks document counts; for Level 2
and 3 checks, verify against a JSONL or Parquet export of the source
(`verify --from jsonl --uri ...`) and rely on shadow reads for live parity.

Reference pages:

- [Query and filter cheat sheet](query-cheat-sheet.md): BM25, kNN, hybrid RRF,
  filters, aggregations, pagination and conditional upserts, side by side for
  Elasticsearch/OpenSearch, Turbopuffer and LanceDB against `/v1`, Python and
  TypeScript.
- [Verify and cut over](verify-and-cutover.md): `kosha migrate verify` levels,
  CI gate exit codes, and the `DualWriter` / `ShadowReader` helpers.
- [Bulk-backfill sizing and tuning](bulk-backfill-sizing.md): HTTP versus
  offline, batch sizes, worker counts, and S3-WAL flush and compaction settings.
- [HTTP API](../reference/http-api.md), [SDK contract](../../clients/SDK.md),
  [OpenSearch compatibility matrix](../compat/opensearch.md).

## Zero-downtime cutover playbook

Reads stay on the source until step 6. Each step has an exit check; do not move
on until it passes.

### 1. Inspect the source and your queries

```bash
# Schema, partitions, counts and warnings, without writing anything
kosha migrate --from elasticsearch --uri "$ES_URL" --index products \
  --namespace products --dry-run --emit-schema ./products-schema.json

# Elasticsearch / OpenSearch: score a captured _search log
kosha migrate analyze-queries --from elasticsearch --input ./queries.jsonl
```

Exit check: every field you filter, sort or aggregate on maps to the type you
expect in `products-schema.json` (edit it and pass `--schema` if not), and the
query report has no unsupported clauses in your top query shapes. Rewrites are
in the [cheat sheet](query-cheat-sheet.md).

### 2. Create the schema and smoke-test a scratch namespace

```bash
kosha migrate --from elasticsearch --uri "$ES_URL" --index products \
  --namespace products-smoke --schema ./products-schema.json --limit 10000

kosha migrate verify --from elasticsearch --uri "$ES_URL" --index products \
  --namespace products-smoke --allow-extra --sample 200
```

Point a staging build of your application at `products-smoke` and run your
real queries. Exit check: results look right, and the latency and recall of
your main query shapes are acceptable. Delete the scratch namespace afterwards
(`DELETE /v1/namespaces/products-smoke`).

### 3. Full backfill

Size the run with the [sizing guide](bulk-backfill-sizing.md) first: below
~10M rows per namespace use HTTP; above it, or with large vectors, consider the
offline path.

```bash
kosha migrate --from elasticsearch --uri "$ES_URL" --index products \
  --namespace products --schema ./products-schema.json \
  --workers 8 --batch-size 500 \
  --checkpoint-file ./products.ckpt.json --dlq ./products.dlq.jsonl
# interrupted? re-run the same command with --resume
```

Note the time you started; step 4 catches up from it. Exit check: the summary
shows the expected count, the post-copy count check passes, and the DLQ file
is empty (or every line in it is understood).

### 4. Dual-write and delta sync

Turn on dual writes in the application so every new write reaches both
engines, then copy what changed during the backfill:

```bash
kosha migrate --from elasticsearch --uri "$ES_URL" --index products \
  --namespace products --since-field updated_at --since 2026-12-01T00:00:00Z \
  --reconcile-deletes
```

```python
from kosha_client import CutoverMode, DualWriter, Kosha

products = Kosha().namespace("products")
writer = DualWriter(
    primary_upsert=lambda docs: legacy_bulk_index(docs),  # your existing write
    kosha_upsert=lambda docs: products.upsert(docs),
    primary_delete=lambda ids: legacy_delete(ids),
    kosha_delete=lambda ids: products.delete(ids),
    mode=CutoverMode.SHADOW,  # source stays primary; Kosha writes are best-effort
    async_secondary=True,
)
writer.upsert([{"id": "p1", "title": "..."}])
```

The TypeScript `DualWriter` takes the same options in camelCase
(`primaryUpsert`, `koshaUpsert`, `asyncSecondary`, ...); see
[verify-and-cutover.md](verify-and-cutover.md#2-zero-downtime-cutover-pattern-dual-write--async-shadow-read).
Turbopuffer takes the same `--since-field` / `--since` flags; LanceDB uses
`--from-version` with the version the backfill read. For
sources without delta support, start dual writes **before** the backfill, so
the backfill and the dual writes overlap and no write is missed. Exit check: the
delta pass copies only recent documents, and the dual-writer reports no
secondary failures.

### 5. Gate on parity and recall

```bash
kosha migrate verify --from elasticsearch --uri "$ES_URL" --index products \
  --namespace products --sample 1000 --queries ./queries.jsonl --top-k 10 \
  --min-overlap 0.9 --min-recall 0.95 --min-ndcg 0.9 \
  --report-json ./verify.json --report-md ./verify.md
```

It exits non-zero if any gate fails, so it can run in CI. Run it again after
the shadow-read window: enable `ShadowReader` so production queries also run
against Kosha in the background and log overlap, while users still see the
source's results. Exit check: `verify` passes and shadow-read overlap is stable
over a representative traffic window.

### 6. Switch reads, then retire the source

Flip reads to Kosha by setting `mode=CutoverMode.PRIMARY_KOSHA` on the
`ShadowReader` and `DualWriter` (or a feature flag or a client config change;
with the OpenSearch-compatible routes, point the client's base URL at Kosha).
Keep reverse dual writes to the source on for a rollback window, typically a
few days, so you can flip back without data loss. Then stop writing to the
source, remove the dual-writer, and decommission the source cluster. Restore
any bulk-load server settings to their defaults (see the
[sizing guide](bulk-backfill-sizing.md#server-settings-during-the-load-ingest-pod)).
