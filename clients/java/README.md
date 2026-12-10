# kosha-client (Java 17+ SDK)

Official Java 17+ SDK for [Kosha](https://github.com/decover-tech/kosha) (BM25, kNN, and hybrid search). Implements the shared Kosha SDK contract ([`clients/SDK.md`](../SDK.md)) and retry policy ([`clients/conformance/RETRY.md`](../conformance/RETRY.md)), with JSpecify `@NullMarked` / `@Nullable` annotations for null-safe interoperability with Java 17+, Kotlin, and Scala.

## Install

### Maven

```xml
<dependency>
  <groupId>com.decoverai</groupId>
  <artifactId>kosha-client</artifactId>
  <version>0.1.0</version>
</dependency>
```

### Gradle (Kotlin DSL)

```kotlin
implementation("com.decoverai:kosha-client:0.1.0")
```

Runtime dependencies are minimal: `jackson-databind` and `jspecify`. HTTP transport uses the JDK 17+ standard library `java.net.http.HttpClient`.

## Quickstart

```bash
export KOSHA_HOST=http://localhost:8080
export KOSHA_API_KEY=sk-kosha-dev
```

```java
import com.decoverai.kosha.F;
import com.decoverai.kosha.Kosha;
import com.decoverai.kosha.Namespace;
import com.decoverai.kosha.NamespaceOptions;
import com.decoverai.kosha.SearchHit;
import com.decoverai.kosha.SearchOptions;
import com.decoverai.kosha.SearchResult;
import java.util.List;
import java.util.Map;

public class Main {
    public static void main(String[] args) {
        Kosha client = Kosha.fromEnv();
        Namespace docs = client.namespace(
                "demo",
                NamespaceOptions.builder().type("status", "keyword").build());

        docs.create();
        docs.upsert(List.of(
                Map.of("id", "1", "title", "breach of contract", "status", "open", "year", 2024),
                Map.of("id", "2", "title", "merger antitrust review", "status", "closed", "year", 2023)));

        SearchResult res = docs.search(
                "breach",
                SearchOptions.builder()
                        .filter(F.eq("status", "open"))
                        .limit(5)
                        .build());

        for (SearchHit hit : res.hits()) {
            System.out.printf("%s %.3f %s%n", hit.id(), hit.score(), hit.document().get("title"));
        }
    }
}
```

## Features

- **Ordinary documents:** Plain `Map<String, Object>` documents with deterministic type inference (including `Instant`, `LocalDate`, `OffsetDateTime`, vectors `>= 8`, JSON keyword lists/objects) and declared overrides (`NamespaceOptions`).
- **Wire-level escape hatch:** `ns.nativeHandle()` and `client.request(...)` expose raw `/v1` wire models (`com.decoverai.kosha.generated.WireModels`) generated deterministically from `api/openapi/v1/kosha.openapi.json`.
- **Lexical, semantic, and hybrid search:** `search`, `semanticSearch`, `hybridSearch`, `count`, `aggregate`, and `KoshaSchemas.naturalLanguage()`.
- **Bulk, cursor pagination, and fan-out:** `bulkUpsert` (UTF-8 envelope byte cap, duplicate-ID coalescing, in-flight ID barriers), `iterate` (`search_after` cursor `Iterable<SearchHit>`), and `searchMany` (bounded client-side concurrency up to 32 with per-query error isolation).
- **Normative retries:** Full `RETRY.md` compliance honoring body `retryable`, `details.outcome == "unknown"`, per-route idempotency, `retry_after_ms` / `Retry-After` jitter, `maxRetryAfter`, and `totalBudget`.

## Development

```bash
# Regenerate wire models from api/openapi/v1/kosha.openapi.json
python3 tools/gen_types.py ../../api/openapi/v1/kosha.openapi.json \
  src/main/java/com/decoverai/kosha/generated/WireModels.java

# Unit + shared SDK fixture tests + conformance schema self-check
mvn -B test

# Live conformance suite (requires KOSHA_CONFORMANCE_URL)
mvn -B test -Dtest=ConformanceTest
```
