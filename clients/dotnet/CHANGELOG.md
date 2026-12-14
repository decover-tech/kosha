# Changelog

All notable changes to the Kosha .NET SDK (`Decover.Kosha`) are documented here.

## [0.1.0] - 2026-12-10

### Added

- Initial C# / .NET 8 SDK (`Decover.Kosha`) with zero third-party runtime dependencies implementing `clients/SDK.md` and `clients/conformance/RETRY.md`:
  - `KoshaClient` with `KOSHA_HOST`/`KOSHA_API_KEY` env fallback, `WhoAmIAsync`, `ListNamespacesAsync`, `ListEmbeddingModelsAsync`, `CreateNamespaceAsync`, `DeleteNamespaceAsync`, `SetShardsAsync`, `RequestAsync<T>`, and `RequestJsonAsync`.
  - Immutable `KoshaNamespace` handle with ordinary-document mapping, `CreateAsync`, `GetSchemaAsync`, `PutSchemaAsync`, `SetShardsAsync`, `DropAsync`, `UpsertAsync`, `UpdateAsync`, `BulkUpsertAsync`, `DeleteAsync`, `DeleteWhereAsync`, `FlushAsync`, `StatsAsync`, `GetAsync`, `ExistsAsync`, `SearchAsync`, `SemanticSearchAsync`, `HybridSearchAsync`, `CountAsync`, `AggregateAsync`, `IterateAsync` (`IAsyncEnumerable<SearchHit>`), `SearchManyAsync`, and branch helpers.
  - `NativeNamespace` wire-level escape hatch backed by deterministically generated OpenAPI wire models (`Generated/WireModels.g.cs`).
  - `KoshaSchemas.NaturalLanguage()` preset and `F` filter/aggregation builder (`Eq`, `AnyOf`, `Range`, `Prefix`, `Exists`, `Missing`, `AllOf`, `Either`, `Not`, `GeoDistance`, `Terms`, `Histogram`, `DateHistogram`, `Metric`, `NormalizeFilter`).
  - Normative `RetryPolicy` and `Transport`, structured `KoshaException` hierarchy, shared SDK fixture tests, conformance suite runner, and clean-project quickstart.
