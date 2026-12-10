# Migrating from Pinecone

Move a Pinecone index into Kosha using `kosha migrate --from pinecone`. The
connector supports both **online export** (from the Pinecone data-plane API)
and **offline S3/Parquet export** (for large indexes exported to S3/GCS or
local Parquet files).

## Prerequisites

- Kosha host and API key (`KOSHA_HOST`, `KOSHA_API_KEY`).
- For online export: your Pinecone index host URL (`https://<index>.svc.<env>.pinecone.io`)
  and API key (`--source-api-key` or `KOSHA_MIGRATE_SOURCE_API_KEY`).
- For offline export: local path or `s3://` / `gs://` URI pointing to Pinecone's
  Parquet export directory (with standard AWS/GCP credentials in the environment).

## Option A: Online export

### 1. Dry-run and inspect

```bash
export KOSHA_HOST=https://kosha.example.com
export KOSHA_API_KEY=sk-...
export KOSHA_MIGRATE_SOURCE_API_KEY=pcsk_...

kosha migrate \
  --from pinecone \
  --uri https://my-index-abc123.svc.aped-4627-b74a.pinecone.io \
  --namespace my-index \
  --dry-run
```

Each Pinecone namespace becomes an independent partition streamed in parallel.
To export only specific namespaces, pass `--source-namespace ns1,ns2`.

### 2. Run and resume

```bash
kosha migrate \
  --from pinecone \
  --uri https://my-index-abc123.svc.aped-4627-b74a.pinecone.io \
  --namespace my-index \
  --workers 4 \
  --page-size 100 \
  --checkpoint-file ./pinecone.ckpt.json \
  --dlq ./pinecone.dlq.jsonl
```

Resume an interrupted run by re-running with `--resume`. Completed namespaces
are skipped, and in-progress namespaces skip `/vectors/fetch` calls for pages
already checkpointed.

## Option B: Offline S3 / Parquet export (recommended for 1M+ vectors)

Export your Pinecone index to S3/Parquet, then point `--uri` at the Parquet
prefix or local directory:

```bash
kosha migrate \
  --from pinecone \
  --uri s3://my-bucket/pinecone-export/my-index/ \
  --namespace my-index \
  --workers 8 \
  --checkpoint-file ./pinecone-offline.ckpt.json
```

Offline mode reuses Kosha's Parquet row-group streaming engine, automatically
upgrades `sparse_values` to `SparseVector`, and flattens JSON/struct `metadata`
into top-level Kosha fields.

## Schema and field mapping

| Pinecone field | Kosha field type | Notes |
| --- | --- | --- |
| `values` (online: `vector`, Parquet: `values`) | `Vector` | Preserves vector dimension in `vector_dims`. |
| `sparseValues` / `sparse_values` | `SparseVector` | Queryable via Kosha `sparse_knn`. |
| Namespace name (when non-empty) | `Keyword` (`pinecone_namespace`) | Filterable across merged namespaces; drop with `--exclude pinecone_namespace`. |
| `metadata` keys | Inferred (`Text`, `Keyword`, `Integer`, `Float`, `Boolean`) | Override with `--keyword-field`, `--rename`, or `--schema`. |

## Distance metrics and differences

- Kosha vector search uses cosine similarity. If your Pinecone index uses
  `dotproduct` or `euclidean`, `--dry-run` reports a warning; normalize vectors
  or validate top-k recall on a sample (`--limit 1000`) before cutover.
- Online export uses `/vectors/list` + `/vectors/fetch`, which is supported on
  Pinecone serverless indexes. For pod-based indexes, export to Parquet first and
  use Option B.
