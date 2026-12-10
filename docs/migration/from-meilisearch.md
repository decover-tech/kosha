# Migrating from Meilisearch

Move a Meilisearch index (documents, searchable/filterable/sortable attribute
settings, `_geo`, `_vectors`, and synonyms) into Kosha using
`kosha migrate --from meilisearch`.

## Prerequisites

- Network access to Meilisearch (default port `7700`) and Kosha.
- Meilisearch API key with read access to index settings and documents
  (`--source-api-key` or `KOSHA_MIGRATE_SOURCE_API_KEY`).
- Kosha host and API key (`KOSHA_HOST`, `KOSHA_API_KEY`).

## 1. Dry-run and inspect schema + synonyms

```bash
export KOSHA_HOST=https://kosha.example.com
export KOSHA_API_KEY=sk-...
export KOSHA_MIGRATE_SOURCE_API_KEY=meili-...

kosha migrate \
  --from meilisearch \
  --uri http://meilisearch.internal:7700 \
  --source-collection movies \
  --namespace movies \
  --dry-run
```

`--dry-run` inspects `/indexes/{uid}`, `/settings`, `/stats`, and a document
sample, showing inferred field types and any synonym set that will be created.

## 2. Run the migration

```bash
kosha migrate \
  --from meilisearch \
  --uri http://meilisearch.internal:7700 \
  --source-collection movies \
  --namespace movies \
  --page-size 500 \
  --batch-size 250 \
  --checkpoint-file ./movies.ckpt.json \
  --dlq ./movies.dlq.jsonl
```

Documents are paginated via `GET /indexes/{uid}/documents?limit=...&offset=...`.
Resuming with `--resume` jumps directly to the checkpointed offset without
re-reading earlier pages.

## Schema and synonym mapping

| Meilisearch setting / field | Kosha target | Notes |
| --- | --- | --- |
| `primaryKey` | Document ID | Auto-detected unless `--id-column` is explicitly overridden. |
| `searchableAttributes` | `Text` | Full-text BM25 indexed. |
| `filterableAttributes` / `sortableAttributes` (non-searchable strings) | `Keyword` | Exact filtering & sorting. |
| `_geo` (`{"lat", "lng"}`) | `GeoPoint` | Geo-distance filters. |
| `_vectors` (`default` or named embedders) | `Vector` | `default` maps to `vector`; other embedders keep their names. |
| `synonyms` | Kosha synonym set (`PUT /v1/synonyms/<name>`) | Mutual pairs become `a, b`; one-way rules become `a => a, b, c`. Wired into `default_search_analyzer`. |

Pass `--synonym-set <name>` to customize the target Kosha synonym set name
(defaults to `<index_uid>-synonyms`).

## Notes

- Synonym sets are upserted before the namespace is created so Kosha's schema
  validator immediately accepts `synonym:<name>` in `default_search_analyzer`.
- Use `--keyword-field`, `--rename`, or `--schema` to refine any inferred field
  type before writing.
