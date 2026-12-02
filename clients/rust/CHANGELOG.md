# Changelog

All notable changes to the Kosha Rust SDK (`kosha-client`) are documented here.

## [0.1.0] - 2026-12-01

### Added

- Initial async Rust SDK (`kosha-client`) implementing the shared Kosha SDK contract (`clients/SDK.md`):
  - `Kosha` client with `KOSHA_HOST`/`KOSHA_API_KEY` env fallback, `whoami`, `list_namespaces`, `list_embedding_models`, `create_namespace`, `delete_namespace`, and raw `request()`.
  - Immutable `Namespace` handle with ordinary-document mapping, `upsert`, `update`, `bulk_upsert`, `get`, `exists`, `delete`, `delete_where`, `search`, `semantic_search`, `hybrid_search`, `count`, `aggregate`, `iterate`, `search_many`, `flush`, `stats`, and branch helpers.
  - `NativeNamespace` wire-level escape hatch backed by OpenAPI-generated types (`src/generated.rs`).
  - Filter and aggregation builders (`F::eq`, `F::any_of`, `F::range`, `F::prefix`, `F::exists`, `F::missing`, `F::all_of`, `F::either`, `F::not`, `F::geo_distance`, `F::terms`, `F::histogram`, `F::date_histogram`, `F::metric`).
  - Normative retry policy (`clients/conformance/RETRY.md`), structured `KoshaError`, shared SDK fixture tests, and conformance runner.
