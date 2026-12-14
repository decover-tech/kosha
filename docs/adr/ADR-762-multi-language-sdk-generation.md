# ADR-762: Multi-language SDK generation vs. hand-written facades

- **Status:** Accepted
- **Date:** 2026-12-09
- **Tracking:** [#762](https://github.com/decover-tech/kosha/issues/762) (gate for Wave 2/3 SDKs in Phase W [#765](https://github.com/decover-tech/kosha/issues/765): Java [#760](https://github.com/decover-tech/kosha/issues/760), Ruby [#761](https://github.com/decover-tech/kosha/issues/761), C#/.NET [#763](https://github.com/decover-tech/kosha/issues/763), PHP [#764](https://github.com/decover-tech/kosha/issues/764))
- **Supersedes / Extends:** ADR-351 (TypeScript & Go SDK architecture), PR [#768](https://github.com/decover-tech/kosha/pull/768) (Rust SDK)

## Context

Phase W expands Kosha's official SDK footprint beyond Python, TypeScript, Go, and Rust to Java (JVM), Ruby, C#/.NET, and PHP. Before implementing four new SDKs, we evaluated whether to adopt a multi-language OpenAPI SDK generator (Stainless, Speakeasy, Microsoft Kiota, or OpenAPI Generator) instead of continuing the ADR-351 pattern ("OpenAPI-generated wire types + thin hand-written idiomatic facade") already proven across TypeScript, Go, and Rust.

### What `api/openapi/v1/kosha.openapi.json` actually looks like

Inspecting the checked-in contract (`api/openapi/v1/kosha.openapi.json`, OpenAPI 3.0.3, contract revision `1.14.0`):

| Metric | Value |
| --- | --- |
| Document size | 13,186 lines (`OpenAPI 3.0.3`, contract revision `1.14.0`, single tag `KoshaService`) |
| Paths / Operations | 36 paths, 45 public operations (18 `stable`, 27 `beta`; 14 core SDK ops covered by `clients/conformance`, remainder reachable via `request()`) |
| Component schemas | 104 schemas (26 declare `required`; 16 synthetic `KoshaService*Body` grpc-gateway duplicates alongside `v1*Request`) |
| Polymorphic combinators | 0 `oneOf`, 0 `anyOf`, 0 `allOf`, 0 `discriminator` |
| Open/untyped objects & `any` fields | **48** open `type: object` properties (`filter`, `aggs`, `highlight`, `sort[]`, `rank_by`, `compute`, `details`, `aggregations`, `timings`, `embedding`, 12 opaque `body` wrappers) + **8** completely untyped (`any`) properties (`fuzziness`, `version`, `vectors`, `sort[]`, ...) |
| String enums & wire values | 22 string enums; `Document { id, fields: [{ name, field_type, value: string }] }` encodes all field values as strings (explicitly not proto3 canonical JSON per `docs/api/versioning.md`) |

Because Kosha's `/v1` API is deliberately small, stable, and strictly additive (see [docs/api/versioning.md](../api/versioning.md)), the hard engineering surface of a Kosha SDK is **not** binding 45 HTTP endpoints—it is implementing four normative client-side layers pinned by `clients/SDK.md`, `clients/conformance/RETRY.md`, `clients/conformance/sdk/*.json`, and `clients/conformance/cases/*.json`:

1. **Ordinary-document mapping (`clients/SDK.md`, `clients/conformance/sdk/documents.json`):**
   - Plain objects with non-empty string or integer `id` promoted to a `Keyword` field named `"id"`.
   - Deterministic type inference (string -> `Text`, finite number without `.0` when integral -> `Float`, bool -> `Boolean`, date/time -> `Date`, numeric list of length `>= 8` -> `Vector`, shorter numeric lists / string lists / nested maps -> `Keyword` JSON, `null` omitted on `upsert` and rejected as a config error on `update`).
   - Per-handle `types` overrides (`keyword`, `integer`, `float`, `date`, `boolean`, `vector`, `geo_point`, `text`) with strict pre-flight validation.
   - Result normalization (`clients/conformance/sdk/results.json`): separating `id`/`score`/`highlight`/`rank_details`/`fused_score`/`rerank_score` from `document`, setting `total_exact = (total_hits_relation != "gte")`, and preserving every diagnostic signal (`consistency_fallback`, `knn_degraded_segments`, `rerank_degraded`, `timings`, etc.) while tolerating unknown future fields.
2. **Normative retry policy (`clients/conformance/RETRY.md`, `cases/retry.json`):**
   - Server body `retryable` boolean wins over HTTP status code (e.g., `429` with `retryable: false` is tried once).
   - Exception to rule 1: `details.outcome == "unknown"` overrides `retryable: true` and retries **only** if the operation is idempotent (or the caller opted into `retry_non_idempotent`).
   - Exact per-route idempotency table (`GET`/`HEAD`, `POST /v1/namespaces/{ns}/{search,exists,documents,replace,delete,flush}`, `DELETE /v1/namespaces/{ns}` are idempotent; `POST /v1/namespaces`, `/schema`, `/shards`, `/branch`, `DELETE .../branch`, and arbitrary `request()` are not).
   - Server delay precedence: JSON body `retry_after_ms` -> `Retry-After` header (delta-seconds or HTTP-date) + `0..100 ms` jitter -> full-jitter exponential backoff (`250 ms * 2^retry`, cap `8 s`).
   - Immediate abort without sleeping when server delay exceeds `maxRetryAfter` (`30 s`) or when `elapsed + delay > totalBudget` (`60 s`).
   - Byte-for-byte request payload replay across attempts.
3. **Stable cursor pagination (`search_all` / `iterate`, `cases/pagination.json`):**
   - Rejects `from`, `search_after`, `rerank`, `knn`, `rank`, `mode=semantic|hybrid` pre-flight.
   - Appends `_id: asc` tie-break, preserves sort fields in `source_includes` / strips them from `source_excludes`.
   - Builds `search_after` cursors from stored fields, including selecting the smallest (asc) or largest (desc) element of JSON-encoded multi-valued list fields (`pagination.by_list_keyword`).
4. **Byte-capped bulk ingestion (`bulk_index` / `bulk_upsert`, `cases/bulk.json`):**
   - Exact UTF-8 byte counting including the `{"documents":[...]}` envelope (`bulk.byte_cap_body` with multibyte CJK payloads against a 4096-byte tenant limit).
   - Bounded concurrency, within-batch duplicate-ID coalescing (last wins), and in-flight ID barriers so duplicate IDs never race out of order.
   - `on_error: "stop"` (`BulkError` with partial results) vs. `"continue"`.

## Options evaluated

### Option A: Commercial managed SDK generators (Stainless, Speakeasy)

- **Strengths:** Polished generated client ergonomics, built-in retry hooks and pagination helpers for standard REST APIs, automated PRs on spec changes.
- **Gaps against Kosha's contract:**
  - **Ordinary-document facade cannot be generated:** Neither Stainless nor Speakeasy can synthesize Kosha's ordinary-document inference table (`MIN_VECTOR_DIM = 8`, `null` omission vs. rejection, `id` promotion, `F.*` filter string-coercion builders, immutable `Namespace` handles with `with_options`). We would still hand-write and maintain the entire ordinary-document facade on top of the generated client in every language.
  - **Retry semantics require custom transport overrides:** `details.outcome == "unknown"` overriding `retryable: true`, body `retry_after_ms` precedence over `Retry-After`, exact per-route idempotency rules, and `totalBudget` pre-sleep checks cannot be expressed in OpenAPI 3.0.3 or standard Stainless/Speakeasy retry config without custom code hooks per language.
  - **Pagination & bulk are bespoke:** Multi-value JSON-list cursor extraction (`sort_value_of`) and UTF-8 envelope byte-capped batching with in-flight ID barriers require custom hand-written modules in every language anyway.
  - **External SaaS / proprietary config lock-in & licensing cost:** Requires hosted SaaS credentials or proprietary CLI binaries outside the open-source Apache-2.0 repository, making community contributions and deterministic offline `make clients-gen-check` harder.

### Option B: Open-source full-client generators (Microsoft Kiota, OpenAPI Generator)

- **Strengths:** Apache-2.0 / MIT licensed, broad language coverage (Java, Ruby, C#, PHP).
- **Gaps against Kosha's contract:**
  - **Heavy runtime dependency footprint:** Kiota requires 5–8 `@microsoft/kiota-*` / `Microsoft.Kiota.*` / `com.microsoft.kiota:*` runtime packages per language (abstractions, HTTP, JSON serialization, auth); OpenAPI Generator pulls OkHttp/Gson (Java), Typhoeus/Faraday (Ruby), RestSharp/Polly (C#), or Guzzle + generated boilerplate (PHP). Compare this against Kosha's lightweight ethos (Go: stdlib only; TS: zero deps; Python: stdlib only).
  - **Poor idiomatic ergonomics on open-object schemas:** Because 50 properties in `kosha.openapi.json` are open `type: object` (filters, aggregations, highlights, sort specs, timings), Kiota and OpenAPI Generator emit awkward `UntypedNode` / `AdditionalDataHolder` / `Map<String, Object>` wrapper trees and verbose request-builder chains (`client.v1().namespaces().byNamespace(ns).search().post(...)`), forcing us to hide them completely behind a hand-written facade.
  - **Non-deterministic CI & version churn:** Running JVM-based OpenAPI Generator or Kiota in `make clients-gen-check` adds multi-hundred-MB toolchains to CI and produces noisy diffs across generator patch releases.
  - **Same hand-written core required:** Retry (`RETRY.md`), ordinary-document encoding/decoding, `F.*` builders, `search_all`, and `bulk_index` still have to be hand-written in full.

### Option C: Generated OpenAPI wire models + thin hand-written facade (ADR-351 / Rust pattern)

This extends the architecture already shipped in TypeScript (`openapi-typescript`), Go (`oapi-codegen` models-only), and Rust (`clients/rust/tools/gen_types.py` — 204 lines of stdlib Python):

```text
proto/kosha/v1/*.proto
  -> make openapi -> api/openapi/v1/kosha.openapi.json (checked in)
  -> make clients-gen
       -> clients/typescript/src/generated/schema.ts         (openapi-typescript)
       -> clients/go/zz_generated_types.go                   (oapi-codegen models-only)
       -> clients/rust/src/generated.rs                      (stdlib Python gen_types.py)
       -> clients/java/.../generated/*.java                  (stdlib Python gen_types.py)
       -> clients/ruby/lib/kosha/generated.rb                (stdlib Python gen_types.py)
       -> clients/dotnet/src/Decover.Kosha/Generated/*.g.cs  (stdlib Python gen_types.py)
       -> clients/php/src/Generated/WireModels.php           (stdlib Python gen_types.py)
```

- **Strengths:**
  - **100% contract fidelity:** Each SDK directly implements `clients/SDK.md`, `clients/conformance/RETRY.md`, `search_all`, and `bulk_index` with zero fighting against generated HTTP middleware.
  - **Minimal / zero runtime dependencies:**
    - Java 17+: `java.net.http.HttpClient` (JDK stdlib) + Jackson (JSON) + JSpecify (`@Nullable` for Kotlin/Scala).
    - Ruby 3.1+: **zero runtime dependencies** (stdlib `Net::HTTP`, `JSON`, `URI`, `Time`).
    - C# / .NET 8+: **zero third-party runtime dependencies** (`System.Net.Http.HttpClient` + `System.Text.Json`).
    - PHP 8.1+: native cURL / `curl_multi` transport with optional PSR-18 (`psr/http-client`) adapter for Laravel/Symfony/Guzzle.
  - **Zero-friction CI drift detection:** Every `gen_types.py` uses stdlib Python 3 only, runs in <100 ms in `make clients-gen-check`, produces deterministic byte-for-byte output, and breaks the build immediately if a proto/OpenAPI schema rename drifts from the SDK.
  - **Bounded maintenance cost:** The entire hand-written transport + retry + pagination + bulk + ordinary-document facade is ~1,200–1,800 LOC per language. Because `/v1` is strictly additive and `clients/conformance` pins all runtime behavior automatically across every SDK in CI, ongoing maintenance is low and predictable.

## Comparison summary

| Criterion | Option A (Stainless / Speakeasy) | Option B (Kiota / OpenAPI Gen) | Option C (Generated models + hand-written facade) |
| --- | --- | --- | --- |
| `clients/SDK.md` ordinary-document contract | Must hand-write facade anyway | Must hand-write facade anyway | Native fit |
| `RETRY.md` (`unknown` outcome, `retry_after_ms`, budget, idempotency) | Requires per-lang transport overrides | Requires per-lang transport overrides | Exact, direct implementation |
| `search_all` list-cursor & `bulk_index` UTF-8 byte cap | Must hand-write | Must hand-write | Exact, direct implementation |
| Runtime dependencies | Medium + vendor runtime | Heavy (Kiota / OkHttp / RestSharp) | Zero (Go, TS, Ruby, .NET) or minimal (Rust, Java, PHP) |
| CI `make clients-gen-check` determinism | External SaaS / closed CLI | Heavy JVM/CLI download | Stdlib Python (<100 ms, deterministic) |
| Idiomatic Kotlin/Scala, Rails, .NET async, Laravel ergonomics | Good for REST, awkward for facade | Verbose / non-idiomatic | Fully idiomatic per ecosystem |
| Apache-2.0 contributor ergonomics | Vendor-gated | Complex templates | Plain language source files |

## Decision

We adopt **Option C — OpenAPI-generated wire models (`tools/gen_types.py`, stdlib Python) + thin hand-written idiomatic facades** — for Java (`clients/java`), Ruby (`clients/ruby`), C#/.NET (`clients/dotnet`), and PHP (`clients/php`), matching TypeScript, Go, and Rust.

### Mandatory guardrails for every SDK

1. **Schema drift gate:** Each SDK ships a deterministic stdlib-Python wire model generator wired into `make clients-gen` and verified clean by `make clients-gen-check`.
2. **Offline contract fixtures:** Each SDK's unit tests load and assert 100% of `clients/conformance/sdk/documents.json` and `clients/conformance/sdk/results.json`.
3. **Live conformance suite:** Each SDK implements a conformance runner covering every op and matcher in `clients/conformance/case.schema.json` (verified by a schema self-check test) and passes 100% of `clients/conformance/cases/*.json` via `clients/conformance/run.sh`.
4. **Onboarding & release parity:** Each SDK ships a clean-project quickstart under `clients/examples/quickstart/<lang>/`, wired into `clients/examples/quickstart/run.sh`, `.github/workflows/sdk-onboarding.yml`, `.github/workflows/clients.yml`, and `.github/workflows/release-clients.yml`.

## Revisit triggers

Re-evaluate full-client generation if a future `/v2` API grows beyond ~100 strongly-typed non-polymorphic endpoints or if the number of supported languages exceeds 10 and per-language endpoint binding becomes the dominant maintenance cost.
