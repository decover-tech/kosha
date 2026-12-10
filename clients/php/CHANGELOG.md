# Changelog

All notable changes to the Kosha PHP SDK (`decover/kosha`) are documented here.

## [0.1.0] - 2026-12-10

### Added

- Initial PHP 8.1+ SDK (`decover/kosha`) implementing the shared Kosha SDK contract (`clients/SDK.md`):
  - `Kosha` client (`Kosha::VERSION = '0.1.0'`) with `KOSHA_HOST`/`KOSHA_API_KEY` env fallback, `fromEnv()`, `whoami()`, `listNamespaces()`, `listEmbeddingModels()`, `createNamespace()`, `deleteNamespace()`, `setShards()`, `request()`, and `Kosha::NATURAL_LANGUAGE_SCHEMA`.
  - Pluggable HTTP transport layer (`HttpTransportInterface`) with default `CurlTransport` (keep-alive + `curl_multi` bounded concurrency) and `Psr18Transport` (PSR-18/PSR-17 adapter for Guzzle, Symfony HttpClient, Laravel).
  - Immutable `KoshaNamespace` handle with ordinary-document mapping, `withOptions()`, `create()`, `getSchema()`, `putSchema()`, `setShards()`, `drop()`, `upsert()`, `update()`, `bulkUpsert()`, `delete()`, `deleteWhere()`, `flush()`, `stats()`, `get()`, `exists()`, `search()`, `semanticSearch()`, `hybridSearch()`, `count()`, `aggregate()`, `iterate()`, `searchMany()`, and branch helpers.
  - `NativeNamespace` wire-level escape hatch backed by deterministic OpenAPI-generated `Decover\Kosha\Generated\WireModels`.
  - Filter and aggregation builders (`F::eq`, `F::anyOf`, `F::range`, `F::prefix`, `F::exists`, `F::missing`, `F::allOf`, `F::either`, `F::not`, `F::geoDistance`, `F::terms`, `F::histogram`, `F::dateHistogram`, `F::metric`, `F::normalizeFilter`).
  - Normative retry policy (`clients/conformance/RETRY.md`), structured `KoshaException` hierarchy, shared SDK fixture tests, and conformance runner.
