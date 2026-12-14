# Migrating from Typesense

Move a Typesense collection (schema, vector fields, geopoints, synonyms, and
documents) into Kosha using `kosha migrate --from typesense`.

## Prerequisites

- Network access to Typesense (default port `8108`) and Kosha.
- Typesense API key (`--source-api-key` or `KOSHA_MIGRATE_SOURCE_API_KEY`, sent
  as `X-TYPESENSE-API-KEY`).
- Kosha host and API key (`KOSHA_HOST`, `KOSHA_API_KEY`).

## 1. Dry-run and inspect schema + synonyms

```bash
export KOSHA_HOST=https://kosha.example.com
export KOSHA_API_KEY=sk-...
export KOSHA_MIGRATE_SOURCE_API_KEY=ts-...

kosha migrate \
  --from typesense \
  --uri http://typesense.internal:8108 \
  --source-collection products \
  --namespace products \
  --dry-run
```

`--dry-run` reads `GET /collections/{collection}` and
`GET /collections/{collection}/synonyms` and prints the Kosha field mapping and
synonym set without writing data.

## 2. Run the migration

```bash
kosha migrate \
  --from typesense \
  --uri http://typesense.internal:8108 \
  --source-collection products \
  --namespace products \
  --batch-size 250 \
  --checkpoint-file ./products.ckpt.json \
  --dlq ./products.dlq.jsonl
```

Documents are streamed line-by-line from Typesense's JSONL export endpoint
(`GET /collections/{collection}/documents/export`). If interrupted, re-run with
`--resume` to skip records already checkpointed.

## Schema and synonym mapping

| Typesense type / feature | Kosha target | Notes |
| --- | --- | --- |
| `string` (`facet: false`) | `Text` | Full-text BM25 indexed. |
| `string` (`facet: true`) / `string[]` | `Keyword` | Exact filtering and aggregations. |
| `int32` / `int64` / `int32[]` / `int64[]` | `Integer` | Range & term filters. |
| `float` / `float[]` (no `num_dim`) | `Float` | Range & term filters. |
| `float[]` (`num_dim > 0`) | `Vector` | Preserves `num_dim` in `vector_dims`. |
| `bool` / `bool[]` | `Boolean` | Exact-match filter. |
| `geopoint` (`[lat, lon]`) | `GeoPoint` | Mapped automatically. |
| `object` / `object[]` / `auto` | `Keyword` | Serialized as JSON string (warning emitted in `--dry-run`). |
| Multi-way synonyms (`synonyms: [...]`) | Kosha synonym set (`a, b, ...`) | Created via `PUT /v1/synonyms/<name>`. |
| One-way synonyms (`root`, `synonyms`) | Kosha synonym set (`root => root, a, b`) | Wired into `default_search_analyzer`. |

Pass `--synonym-set <name>` to customize the target Kosha synonym set name
(defaults to `<collection>-synonyms`).

## Notes

- Wildcard auto-schema fields (such as `.*`) are skipped in the static schema
  and inferred from document values during streaming.
- Synonym sets are upserted before namespace creation so Kosha's schema
  validation accepts `synonym:<name>` immediately.
