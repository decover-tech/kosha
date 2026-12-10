# Changelog

All notable changes to the Kosha Ruby SDK (`kosha-client`) are documented here.

## [0.1.0] - 2026-12-10

### Added

- Initial zero-dependency Ruby SDK (`kosha-client`, Ruby >= 3.1) implementing the shared Kosha SDK contract (`clients/SDK.md`):
  - `Kosha::Client` / `Kosha.new` with `KOSHA_HOST`/`KOSHA_API_KEY` env fallback, `whoami`, `list_namespaces`, `list_embedding_models`, `create_namespace`, `delete_namespace`, `set_shards`, and raw `request`.
  - Immutable frozen `Kosha::Namespace` handle with ordinary-document mapping, `with_options`, `create`, `get_schema`, `put_schema`, `set_shards`, `drop`, `upsert`, `update`, `bulk_upsert`, `delete`, `delete_where`, `flush`, `stats`, `get`, `exists`, `search`, `semantic_search`, `hybrid_search`, `count`, `aggregate`, lazy `iterate`, bounded-concurrency `search_many`, `Kosha::NATURAL_LANGUAGE_SCHEMA`, and branch helpers (`create_branch`, `list_branches`, `delete_branch`).
  - `Kosha::NativeNamespace` wire-level escape hatch backed by deterministic OpenAPI-generated wire models (`lib/kosha/generated.rb` via `tools/gen_types.py`).
  - Filter and aggregation builders (`Kosha::F.eq`, `any_of`, `range`, `prefix`, `exists`, `missing`, `all_of`, `either`, `not`, `geo_distance`, `terms`, `histogram`, `date_histogram`, `metric`, `normalize_filter`).
  - Normative retry policy (`clients/conformance/RETRY.md`), structured `Kosha::Error` hierarchy (`ConfigError`, `ConnectionError`, `TimeoutError`, `BulkError`), shared SDK fixture tests, and conformance runner.
