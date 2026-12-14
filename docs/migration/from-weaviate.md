# Migrating from Weaviate

Move a Weaviate class (properties, dense vectors, and named vectors) into Kosha
using `kosha migrate --from weaviate`.

## Prerequisites

- Network access to Weaviate REST API (default port `8080` or Weaviate Cloud URL)
  and Kosha.
- Weaviate API key if enabled (`--source-api-key` or `KOSHA_MIGRATE_SOURCE_API_KEY`).
- Kosha host and API key (`KOSHA_HOST`, `KOSHA_API_KEY`).

## 1. Dry-run and inspect schema

```bash
export KOSHA_HOST=https://kosha.example.com
export KOSHA_API_KEY=sk-...
export KOSHA_MIGRATE_SOURCE_API_KEY=weaviate-...

kosha migrate \
  --from weaviate \
  --uri http://weaviate.internal:8080 \
  --source-collection Article \
  --namespace articles \
  --dry-run
```

For multi-tenant classes, pass `--source-tenant <tenant-name>`.

## 2. Run the migration

```bash
kosha migrate \
  --from weaviate \
  --uri http://weaviate.internal:8080 \
  --source-collection Article \
  --namespace articles \
  --page-size 500 \
  --batch-size 250 \
  --checkpoint-file ./article.ckpt.json \
  --dlq ./article.dlq.jsonl
```

Objects are streamed with Weaviate's cursor-based `after` pagination
(`GET /v1/objects?class=...&include=vector&after=<id>`). To resume after an
interruption, re-run with `--resume`; already-checkpointed pages fast-forward
without fetching vectors.

## Schema and field mapping

| Weaviate type | Kosha field type | Notes |
| --- | --- | --- |
| `text` / `text[]` (`tokenization: "field"`) | `Keyword` | Exact-match filtering. |
| `text` / `text[]` (other tokenizations) | `Text` | Full-text BM25 indexed. |
| `string` / `string[]` | `Keyword` | Exact-match filtering. |
| `int` / `int[]` | `Integer` | Range & term filters. |
| `number` / `number[]` | `Float` | Range & term filters. |
| `boolean` / `boolean[]` | `Boolean` | Exact-match filter. |
| `date` / `date[]` | `Date` | ISO-8601 timestamps. |
| `geoCoordinates` (`latitude`, `longitude`) | `GeoPoint` | Mapped automatically. |
| `uuid` / `uuid[]` | `Uuid` | Preserved directly. |
| Single `vector` / named `vectors` | `Vector` | Named vectors keep their names; unnamed uses `vector`. |
| `object` / `blob` / cross-references | `Keyword` | Serialized as JSON string (warning emitted in `--dry-run`). |

## Notes

- Weaviate object UUIDs become Kosha document IDs.
- Kosha vector search uses cosine similarity; `--dry-run` warns if the class
  uses a non-cosine distance metric (`dot`, `l2-squared`, `hamming`, `manhattan`).
