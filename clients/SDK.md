# The Kosha SDK contract

One contract for the Python (`kosha-client`), TypeScript (`@decover/kosha`)
and Go (`github.com/decover-tech/kosha/clients/go`) SDKs (Phase M, #590). The
same application code works against managed and self-hosted Kosha: only
`KOSHA_HOST` and `KOSHA_API_KEY` change.

Shared fixtures in [`conformance/sdk/`](conformance/sdk) pin the document
mapping and result normalization; each SDK's tests load them.

## Client

| | Python | TypeScript | Go |
| --- | --- | --- | --- |
| Create | `Kosha()` / `AsyncKosha()` | `new Kosha()` | `kosha.NewClient()` |
| Endpoint | `host` arg, then `KOSHA_HOST` | `baseUrl`, then `KOSHA_HOST` | `WithBaseURL`, then `KOSHA_HOST` |
| API key | `api_key` arg, then `KOSHA_API_KEY` | `apiKey`, then `KOSHA_API_KEY` | `WithAPIKey`, then `KOSHA_API_KEY` |
| Unknown option | `TypeError` | `KoshaConfigError` | compile error |
| Close | `close()` / `with`; `aclose()` / `async with` | nothing to close | nothing to close |
| Raw request | `kosha.request(method, path, body)` | `kosha.request(method, path, body)` | `client.Do(ctx, method, path, body, &out)` |

An explicit argument always beats the environment. A missing key is a
configuration error before any request (Python falls back to
`http://localhost:8080` for the endpoint, for local development only).

## Namespace handles

`kosha.namespace(name, types=..., consistency=...)` (Go:
`client.Namespace(name, kosha.WithTypes(...), kosha.WithConsistency(...))`)
returns an immutable handle. Creating one sends nothing; share it across
threads and tasks. `with_options` / `withOptions` / `WithOptions` returns a
new handle. `ns.native` (Go: `ns.Native()`) is the wire-level handle that
takes field arrays and raw request bodies; it is the escape hatch for any
native option the facade does not wrap.

`ns.create(schema=None, exist_ok=True)` is repeatable: an existing
namespace returns `created: false`. `put_schema` declares field types and
embedding models and can be rerun.

## Ordinary documents

A document is a plain object with an `id` (non-empty string, or integer,
sent as its decimal string) and user fields:

| Value | Stored as |
| --- | --- |
| string | `Text` (full-text searchable) |
| number | `Float` (written without `.0` when integral, so all SDKs agree) |
| boolean | `Boolean` |
| date / datetime / `Date` / `time.Time` | `Date` (ISO 8601) |
| numeric list of 8 or more | `Vector` |
| shorter numeric list, string list, nested object | `Keyword` holding JSON |
| `null` / `None` / `nil` | absent after `upsert`; rejected by `update` |
| anything else, NaN, infinity | configuration error; nothing is sent |

Declared types override inference for ambiguous values: `types={"status":
"keyword", "count": "integer", "at": "date", "emb": "vector", "loc":
"geo_point"}`. A value that does not fit its declared type is an error.

The `id` is also written as a `Keyword` field named `id`, so `get`,
`delete(ids)` and filters can select it. Reads return user fields plus `id`;
scores and metadata are never mixed into the document.

`upsert` replaces whole documents (fields not sent are gone). `update`
merges the given fields into the stored document. `bulk_upsert` takes the
same documents, in batches capped by count and bytes, preserving the order
of duplicate ids within the stream; failed batches are reported per batch
(`BulkError` / `on_error`).

## Reads

| Operation | Meaning |
| --- | --- |
| `get(id)` | the stored document, or `None` / `undefined` / `found=false` |
| `search(text, filter, fields, select, limit, offset, sort, highlight, rerank, consistency, exact_total, timings)` | lexical BM25; no embeddings needed |
| `semantic_search(field, text= or vector=, k)` | kNN; query text needs the namespace's configured embedding model |
| `hybrid_search(text, field, ...)` | lexical + kNN fused with RRF |
| `count(filter, exact=True)` | `{count, exact}`; `exact: false` means a lower bound |
| `aggregate(aggs, filter)` | named aggregations (`F.terms`, `F.histogram`, `F.date_histogram`, `F.metric`) |
| `iterate(text, page_size)` | every hit by stable cursor (not offset) |
| `search_many(queries, concurrency)` | client-side fan-out, at most 32 at once |

Search results are `{hits, total, total_exact, aggregations, diagnostics}`
(TypeScript: `totalExact`). Each hit is `{id, score, document, highlight,
rank_details, fused_score, rerank_score}`. Unknown response fields stay on
the native response.

`diagnostics` carries every correctness signal the server sent:
`consistency_fallback` (why a strong read was served as eventual), `knn_degraded_segments`,
`knn_filtered_candidates`, `knn_mode`, `exhaustive_search_count`,
`rerank_degraded` and `rerank_degraded_reason` (the rerank step was skipped),
and `timings`. Check them; the SDKs never drop them.

Filters are native clauses built by `F.eq`, `F.any_of`, `F.range_`/`F.range`,
`F.prefix`, `F.exists`, `F.missing`, `F.all_of`, `F.either`, `F.not_`,
`F.geo_distance` (Go: `kosha.Eq`, `kosha.AnyOf`, `kosha.Range`, ...). Values are
sent as strings, as the wire expects.

Not substitutes: `search` is ranked retrieval, not exact grep, and `get`
returns a whole document, not a byte range.

## Pagination, fan-out and concurrency

- `iterate` pages by sort cursor. It rejects `offset`, `rerank` and
  `highlight`; the server rejects cursor pagination of kNN and hybrid
  queries. It is not a snapshot: documents written while iterating may or
  may not appear, and none appears twice under a stable sort.
- `search_many` is N independent requests with bounded concurrency, not a
  server batch. Results come back in input order; one failed query returns
  its error in place and does not fail the others. Cancelling (Python task
  cancellation, TypeScript `signal`, Go `ctx`) stops all of them.
- Writes are visible to `strong` reads (the default) as soon as they are
  acknowledged. No `flush` is needed before reading; `flush` only forces
  segment persistence.

## Errors

Every failure is one error type per SDK (`KoshaError` hierarchy in Python
and TypeScript, `*kosha.Error` in Go) with HTTP status, the server's stable
`code`, `retryable`, `request_id` and the number of attempts. Invalid
arguments are configuration errors raised before a request is sent.
Retries use the same defaults in all SDKs (`RETRY.md`); writes are retried
only when the request cannot have been applied twice.

Branches on a sharded namespace are refused by the server; that error is
raised unchanged.

## The OpenSearch compatibility adapter

Python's `KoshaClient` translates OpenSearch-style calls and stays supported
for migration. It no longer fails silently:

| Call | Behaviour |
| --- | --- |
| a `_source` value Kosha cannot store | `KoshaCompatibilityWarning` (was: dropped silently) |
| `indices.put_mapping`, `put_settings`, `close` | `KoshaCompatibilityWarning`; nothing changes on the server (was: fake success) |
| `indices.flush` | flushes on the server (was: fake success) |
| search responses | add `kosha` (diagnostics) and `_rank_details` per hit |

`KOSHA_COMPAT_STRICT=1` turns every warning into `KoshaConfigError`. Strict
becomes the default in the next major release. New code should use
`Kosha` / `Namespace`.

## Compatibility matrix

| SDK | Version | Install | Server |
| --- | --- | --- | --- |
| Python | 0.5.0 | `pip install kosha-client` | 0.2.0+ |
| TypeScript | 0.2.0 | `npm install @decover/kosha` | 0.2.0+ |
| Go | 0.2.0 | `go get github.com/decover-tech/kosha/clients/go@v0.2.0` | 0.2.0+ |

Releases are tagged `clients/<sdk>/vX.Y.Z`; `release-clients.yml` checks the
package version against the tag, publishes, and `sdk-onboarding.yml` then
installs the published version in a clean project and runs the quickstart
against a server.

## Migrating

| From | To |
| --- | --- |
| `KoshaClient().index(index=, id=, body=)` | `Kosha().namespace(n).upsert({"id": ..., **body})` |
| `KoshaClient().search(index=, body={"query": ...})` | `ns.search(text, filter=F....)` |
| wire `Namespace` / TS `kosha.namespace(n)` taking field arrays | `ns.native` (Go: `client.NativeNamespace(n)`) |
| `native.Namespace.search({...})` | `ns.search(...)`, or keep it via `ns.native` |
| explicit `flush()` before searching | remove it |
