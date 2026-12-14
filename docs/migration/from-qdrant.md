# Migrating from Qdrant

Move a Qdrant collection (dense vectors, named vectors, sparse vectors, and
payload fields) into Kosha using `kosha migrate --from qdrant`.

## Prerequisites

- Network access to Qdrant (REST API, default port `6333`) and Kosha.
- Qdrant API key if authentication is enabled (`--source-api-key` or `KOSHA_MIGRATE_SOURCE_API_KEY`).
- Kosha host and API key (`KOSHA_HOST`, `KOSHA_API_KEY`).

## 1. Dry-run and inspect schema

```bash
export KOSHA_HOST=https://kosha.example.com
export KOSHA_API_KEY=sk-...
export KOSHA_MIGRATE_SOURCE_API_KEY=qdrant-...

kosha migrate \
  --from qdrant \
  --uri http://qdrant.internal:6333 \
  --source-collection articles \
  --namespace articles \
  --dry-run
```

Add `--emit-schema articles-schema.json` to inspect or edit the generated
`NamespaceSchema` before writing, then pass `--schema articles-schema.json` on
the live run.

## 2. Run the migration

```bash
kosha migrate \
  --from qdrant \
  --uri http://qdrant.internal:6333 \
  --source-collection articles \
  --namespace articles \
  --page-size 500 \
  --batch-size 250 \
  --checkpoint-file ./articles.ckpt.json \
  --dlq ./articles.dlq.jsonl
```

If interrupted, resume from the saved checkpoint:

```bash
kosha migrate \
  --from qdrant \
  --uri http://qdrant.internal:6333 \
  --source-collection articles \
  --namespace articles \
  --checkpoint-file ./articles.ckpt.json \
  --resume
```

During resume, pages strictly before the checkpointed offset are fast-forwarded
with `with_payload: false` and `with_vector: false`.

## Schema and field mapping

| Qdrant construct | Kosha field type | Notes |
| --- | --- | --- |
| Unnamed dense vector | `Vector` (`vector`) | Rename with `--rename vector=embedding`. |
| Named dense vector | `Vector` (`<name>`) | Preserves dimension in `vector_dims`. |
| Sparse vector (`indices`, `values`) | `SparseVector` (`<name>`) | Queryable via Kosha `sparse_knn`. |
| Payload `keyword` | `Keyword` | Exact match / filterable. |
| Payload `text` | `Text` | Full-text BM25 indexed. |
| Payload `integer` / `float` / `bool` | `Integer` / `Float` / `Boolean` | Range & term filters. |
| Payload `geo` (`{"lat", "lon"}`) | `GeoPoint` | Geo-distance filters. |
| Payload `datetime` / `uuid` | `Date` / `Uuid` | Preserved directly. |

Unindexed payload keys are inferred from a sample of points. Override any field
with `--keyword-field`, `--vector-field`, `--rename`, `--include`, `--exclude`,
or `--schema`.

## Distance metrics and differences

- Kosha vector search uses cosine similarity. If your Qdrant collection uses
  `Dot`, `Euclid`, or `Manhattan`, `--dry-run` emits a warning; verify ranking
  quality on a sample query set (`--limit 1000`) before cutover.
- Point IDs (integers or UUIDs) are stored as string Kosha document IDs.
