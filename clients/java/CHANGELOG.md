# Changelog

All notable changes to the Kosha Java SDK (`com.decoverai:kosha-client`) are documented here.

## [0.1.0] - 2026-12-10

### Added

- Initial Java 17+ SDK (`com.decoverai:kosha-client:0.1.0`) implementing the shared Kosha SDK contract (`clients/SDK.md`) and ADR-762:
  - `Kosha` client using JDK 17+ `java.net.http.HttpClient`, `KOSHA_HOST`/`KOSHA_API_KEY` env fallback, `whoami`, `listNamespaces`, `listEmbeddingModels`, `createNamespace`, `deleteNamespace`, `setShards`, and raw `request()`.
  - Immutable, thread-safe `Namespace` handle with ordinary-document mapping (`Documents`), `create`, `getSchema`, `putSchema`, `setShards`, `drop`, `upsert`, `update`, `bulkUpsert`, `delete`, `deleteWhere`, `flush`, `stats`, `get`, `exists`, `search`, `semanticSearch`, `hybridSearch`, `count`, `aggregate`, `iterate`, `searchMany`, `createBranch`, `listBranches`, and `deleteBranch`.
  - `NativeNamespace` wire-level handle backed by OpenAPI-generated Jackson models (`com.decoverai.kosha.generated.WireModels`).
  - Fluent filter and aggregation builders (`F.eq`, `F.anyOf`, `F.range`, `F.prefix`, `F.exists`, `F.missing`, `F.allOf`, `F.either`, `F.not`, `F.geoDistance`, `F.terms`, `F.histogram`, `F.dateHistogram`, `F.metric`, `F.normalizeFilter`) and `KoshaSchemas.naturalLanguage()`.
  - Normative retry policy (`clients/conformance/RETRY.md`), structured `KoshaException` hierarchy, JSpecify `@NullMarked`/`@Nullable` annotations, shared SDK fixture tests, and live conformance runner.
