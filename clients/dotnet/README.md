# Decover.Kosha (.NET SDK)

Official C# / .NET 8 SDK for [Kosha](https://github.com/decover-tech/kosha) (BM25, kNN, and hybrid search) with **zero third-party runtime dependencies** (`System.Net.Http.HttpClient` + `System.Text.Json`). Implements the shared Kosha SDK contract ([`clients/SDK.md`](../SDK.md)) and normative retry policy ([`clients/conformance/RETRY.md`](../conformance/RETRY.md)).

## Install

```bash
dotnet add package Decover.Kosha
```

## Quickstart

```bash
export KOSHA_HOST=http://localhost:8080
export KOSHA_API_KEY=sk-kosha-dev
```

```csharp
using Decover.Kosha;

using var client = KoshaClient.FromEnv();
var docs = client.Namespace("demo", new NamespaceOptions
{
    Types = new Dictionary<string, string> { ["status"] = "keyword" },
});

await docs.CreateAsync();
await docs.UpsertAsync(new[]
{
    new Dictionary<string, object?>
    {
        ["id"] = "1",
        ["title"] = "breach of contract",
        ["status"] = "open",
        ["year"] = 2024,
    },
    new Dictionary<string, object?>
    {
        ["id"] = "2",
        ["title"] = "merger antitrust review",
        ["status"] = "closed",
        ["year"] = 2023,
    },
});

var res = await docs.SearchAsync("breach", new SearchOptions
{
    Filter = F.Eq("status", "open"),
    Limit = 5,
});

foreach (var hit in res.Hits)
{
    Console.WriteLine($"{hit.Id} {hit.Score:F2} {hit.Document["title"]}");
}
```

## Features

- **Zero runtime dependencies:** Built strictly on `net8.0` BCL (`HttpClient`, `System.Text.Json`).
- **Ordinary documents:** Plain `Dictionary<string, object?>` documents with automatic type inference (`DateTime`/`DateTimeOffset`/`DateOnly`, `Vector` >= 8 dims, invariant number formatting without `.0`) and declared overrides (`NamespaceOptions.Types`).
- **Native escape hatch:** `ns.Native` (`NativeNamespace`) exposes raw `/v1` wire field arrays and OpenAPI-generated models (`Decover.Kosha.Generated`).
- **Lexical, semantic, and hybrid search:** `SearchAsync`, `SemanticSearchAsync`, `HybridSearchAsync`, `CountAsync`, `AggregateAsync`, `KoshaSchemas.NaturalLanguage()`, and filter/aggregation builders (`F.Eq`, `F.AnyOf`, `F.Range`, `F.Prefix`, `F.Exists`, `F.Missing`, `F.AllOf`, `F.Either`, `F.Not`, `F.GeoDistance`, `F.Terms`, `F.Histogram`, `F.DateHistogram`, `F.Metric`, `F.NormalizeFilter`).
- **Bulk, cursor pagination, and fan-out:** `BulkUpsertAsync` (count/UTF-8 byte-capped batching + duplicate-id ordering & in-flight barriers), `IterateAsync` (`IAsyncEnumerable<SearchHit>` via `search_after`), and `SearchManyAsync` (bounded client-side concurrency up to 32).
- **Resilient transport:** Normative retry policy (`RETRY.md`) honouring `details.outcome == "unknown"`, server `retryable`, `retry_after_ms`, `Retry-After` (delta-seconds or HTTP-date), per-route idempotency, per-attempt timeout, `MaxRetryAfter`, `TotalBudget`, and byte-for-byte payload replay.

## Development

```bash
# Regenerate wire models from api/openapi/v1/kosha.openapi.json
python3 tools/gen_types.py ../../api/openapi/v1/kosha.openapi.json src/Decover.Kosha/Generated/WireModels.g.cs

# Run unit tests, shared SDK fixtures, and schema self-check
dotnet test -c Release

# Run live conformance suite (requires KOSHA_CONFORMANCE_URL)
KOSHA_CONFORMANCE_URL=http://127.0.0.1:18081 \
KOSHA_CONFORMANCE_CONTROL=http://127.0.0.1:18091 \
dotnet test -c Release --filter ConformanceSuiteAsync

# Build NuGet package
dotnet pack src/Decover.Kosha/Decover.Kosha.csproj -c Release
```

## Releasing

Tag `clients/dotnet/vX.Y.Z` after bumping `<Version>` in `src/Decover.Kosha/Decover.Kosha.csproj` and updating `CHANGELOG.md`.
