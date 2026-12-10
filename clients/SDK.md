# The Kosha SDK contract

One contract across the Python (`kosha-client`), TypeScript (`@decover/kosha`),
Go (`github.com/decover-tech/kosha/clients/go`), Rust (`kosha-client`), Java 17+
(`com.decoverai:kosha-client`), Ruby (`kosha-client`), C# / .NET (`Decover.Kosha`),
and PHP (`decover/kosha`) SDKs (Phase M #590, Phase W #757–#765; build strategy
in [ADR-762](../docs/adr/ADR-762-multi-language-sdk-generation.md)). The same
application code works against managed and self-hosted Kosha: only `KOSHA_HOST`
and `KOSHA_API_KEY` change.

Shared fixtures in [`conformance/sdk/`](conformance/sdk) pin the document
mapping and result normalization; each SDK's tests load them.

## Client

| | Python | TypeScript | Go | Rust | Java | Ruby | C# / .NET | PHP |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Create | `Kosha()` / `AsyncKosha()` | `new Kosha()` | `kosha.NewClient()` | `Kosha::from_env()` / `Kosha::builder()` | `Kosha.fromEnv()` / `Kosha.builder()` | `Kosha.new` / `Kosha::Client.new` | `KoshaClient.FromEnv()` / `new KoshaClient()` | `Kosha::fromEnv()` / `new Kosha()` |
| Endpoint | `host` arg, then `KOSHA_HOST` | `baseUrl`, then `KOSHA_HOST` | `WithBaseURL`, then `KOSHA_HOST` | `.base_url(...)`, then `KOSHA_HOST` | `.baseUrl(...)`, then `KOSHA_HOST` | `base_url:`, then `KOSHA_HOST` | `BaseUrl`, then `KOSHA_HOST` | `baseUrl:`, then `KOSHA_HOST` |
| API key | `api_key` arg, then `KOSHA_API_KEY` | `apiKey`, then `KOSHA_API_KEY` | `WithAPIKey`, then `KOSHA_API_KEY` | `.api_key(...)`, then `KOSHA_API_KEY` | `.apiKey(...)`, then `KOSHA_API_KEY` | `api_key:`, then `KOSHA_API_KEY` | `ApiKey`, then `KOSHA_API_KEY` | `apiKey:`, then `KOSHA_API_KEY` |
| Unknown option | `TypeError` | `KoshaConfigError` | compile error | compile error | compile error | `ArgumentError` / `ConfigError` | compile error | `KoshaConfigException` / `Error` |
| Close | `close()` / `with`; `aclose()` / `async with` | nothing to close | nothing to close | nothing to close | `close()` / try-with-resources | nothing to close | `Dispose()` / `using` | nothing to close |
| Raw request | `kosha.request(method, path, body)` | `kosha.request(method, path, body)` | `client.Do(ctx, method, path, body, &out)` | `client.request(method, path, body, opts)` | `kosha.request(method, path, body)` | `kosha.request(method, path, body)` | `client.RequestAsync(method, path, body)` | `$kosha->request($method, $path, $body)` |
| Who am I | `kosha.whoami()` | `kosha.whoami()` | `client.WhoAmI(ctx)` | `client.whoami(None)` | `kosha.whoami()` | `kosha.whoami` | `client.WhoAmIAsync()` | `$kosha->whoami()` |
| Embedding models | `kosha.list_embedding_models()` | `kosha.listEmbeddingModels()` | `client.ListEmbeddingModels(ctx)` | `client.list_embedding_models(None)` | `kosha.listEmbeddingModels()` | `kosha.list_embedding_models` | `client.ListEmbeddingModelsAsync()` | `$kosha->listEmbeddingModels()` |
| Namespaces | `list_namespaces(details=True)` | `listNamespaces()` | `client.ListNamespaces(ctx)` | `client.list_namespaces(None)` | `kosha.listNamespaces()` | `kosha.list_namespaces` | `client.ListNamespacesAsync()` | `$kosha->listNamespaces()` |

An explicit argument always beats the environment. A missing key is a
configuration error before any request (Python falls back to
`http://localhost:8080` for the endpoint, for local development only).

`whoami` (`GET /v1/whoami`, CLI `kosha whoami`) is the setup check: it
returns `{tenant, key: {masked, description, scopes, namespaces,
expires_at}, plan, state}` and never the key itself. A 401 there means the
key, a connection error means the host.

`list_namespaces` returns names; with `details=True` (TypeScript and Go
always) each entry is `{name, documents, segments, manifest_version}`, where
`documents` is the live count from the namespace's published manifest.

`list_embedding_models` returns `{model, provider, dims, distance_metric}`
per model a schema's `embedding` may name on this deployment (`model: "*"`:
the provider takes any id). A schema naming another model is refused at
`create` / `put_schema` with a 400 that lists them.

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
embedding models and can be rerun. `set_shards(n)` (TypeScript `setShards(n)`,
Go `SetShards(ctx, n)`, Rust `set_shards(n, opts)`; also available directly on
the client as `set_shards(name, n)`) calls `POST /v1/namespaces/{ns}/shards`
with `1 <= n <= 256` before the first write on large namespaces (e.g. > ~20M
rows); calling it on a non-empty namespace returns `400` in v1.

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
| `search(text, filter, fields, select, limit, offset, sort, highlight, highlight_tags, operator, rerank, consistency, exact_total, timings)` | lexical BM25; no embeddings needed |
| `semantic_search(field, text= or vector=, k)` | kNN; query text needs the namespace's configured embedding model |
| `hybrid_search(text, field, ...)` | lexical + kNN fused with RRF |
| `count(filter, exact=True)` | `{count, exact}`; `exact: false` means a lower bound |
| `aggregate(aggs, filter)` | named aggregations (`F.terms`, `F.histogram`, `F.date_histogram`, `F.metric`) |
| `iterate(text, page_size)` | every hit by stable cursor (not offset) |
| `search_many(queries, concurrency)` | client-side fan-out, at most 32 at once |

### Natural-language questions

`search` ANDs the words of `text` by default: "what does the user prefer?"
only matches a document containing every word. For questions, use
`operator="or"` (TypeScript `operator: "or"`, Go `Operator: kosha.OperatorOr`):
any word matches and BM25 still ranks documents matching more words first.
Or create the namespace with the natural-language preset, which makes `or`
the namespace's default and adds stopword removal and stemming to every Text
field:

```python
from kosha_client import NATURAL_LANGUAGE_SCHEMA, Kosha

mem = Kosha().namespace("memory")
mem.create(schema={**NATURAL_LANGUAGE_SCHEMA, "fields": {...}})  # TS: NATURAL_LANGUAGE_SCHEMA, Go: kosha.NaturalLanguageSchema()
mem.search("what does the user prefer?")           # match-any, stemmed
mem.search("dark mode", operator="and")            # an explicit operator wins
```

The preset is `{"default_analyzer": ["standard", "stop", "stem"],
"default_operator": "or"}`; analyzers apply to fields indexed after it is
set.

### Search hits

Search results are `{hits, total, total_exact, aggregations, diagnostics}`
(TypeScript: `totalExact`). Unknown response fields stay on the native
response. Each hit:

| Field | Type | Meaning |
| --- | --- | --- |
| `id` | string | the document id |
| `score` | number | BM25 (or kNN similarity); comparable within one result only |
| `document` | object | the stored fields (`select` narrows them); never scores or metadata |
| `highlight` | `{field: [snippet, ...]}` or absent | singular `highlight`, only with `highlight=[fields]` |
| `rank_details` | object or absent | per-retriever ranks for hybrid queries |
| `fused_score`, `rerank_score` | number or absent | RRF and rerank scores |

```json
{"id": "pref", "score": 2.41,
 "document": {"id": "pref", "user_id": "ravi", "text": "I prefer dark mode in every editor"},
 "highlight": {"text": ["I <b>prefer</b> dark mode in every editor"]}}
```

Snippets wrap matched terms in `<b>`/`</b>`. `highlight_tags=("<mark>",
"</mark>")` (TypeScript `highlightTags`, Go `HighlightTags`) changes them;
`("", "")` gives plain text. Snippets are text, not offsets: use `read`
(MCP) for exact spans.

### Visibility: strong, eventual and flush

| | `consistency="strong"` (default) | `consistency="eventual"` |
| --- | --- | --- |
| Sees | every acknowledged write, immediately | the last published segments; lags writes |
| Lag | none | until the next flush (idle flush after about 1 s by default) plus, on another query pod, one manifest poll; no upper bound (measured p99 4.6 s). `max_staleness_seconds` asks for fresher data |
| Cost | reads the ingest node's unflushed tail | cheapest; any query node |

A strong search that meets a manifest publication in flight waits for it
(up to 2 s, `KOSHA_STRONG_PUBLICATION_WAIT_MS`) and then, rather than
failing, answers from the published manifest with
`diagnostics.consistency_fallback` set. `flush()` persists buffered writes
to a segment now; it is never needed for a write to be searchable, and it
does not make an `eventual` read current on other nodes before their next
manifest poll. Guarantees in full: [docs/guarantees.md](../docs/guarantees.md).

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

## Compatibility matrix & SemVer guarantees

| SDK | Status | Version | Install | Server |
| --- | --- | --- | --- | --- |
| Python | GA | 0.5.0 | `pip install kosha-client` | 0.2.0+ |
| TypeScript | GA | 0.2.0 | `npm install @decover/kosha` | 0.2.0+ |
| Go | GA | 0.2.0 | `go get github.com/decover-tech/kosha/clients/go@v0.2.0` | 0.2.0+ |
| Rust | Preview | 0.1.0 | `cargo add kosha-client` | 0.2.0+ |
| Java (JVM 17+) | Preview | 0.1.0 | `com.decoverai:kosha-client:0.1.0` | 0.2.0+ |
| Ruby (3.1+) | Preview | 0.1.0 | `gem install kosha-client` | 0.2.0+ |
| C# / .NET (8.0+) | Preview | 0.1.0 | `dotnet add package Decover.Kosha` | 0.2.0+ |
| PHP (8.1+) | Preview | 0.1.0 | `composer require decover/kosha` | 0.2.0+ |

### SemVer & stability policy

- **GA SDKs (Python, TypeScript, Go):** follow Semantic Versioning — patch releases carry bug fixes only, minor releases are strictly additive across the documented contract above, and any breaking change requires a major release with at least 90 days' deprecation notice in the SDK's `CHANGELOG.md`.
- **Forward compatibility:** every SDK ignores unknown response fields, unknown headers, and unknown server error codes so newer `/v1` servers never break older SDK clients (verified by `clients/conformance/cases/compat.json`).
- **AI framework adapters:** TypeScript (`@decover/kosha/rag`, `@decover/kosha/ai`) and Python (`kosha_client.adapters.{langchain,llamaindex,tools}`) layer exclusively on top of the public `Namespace` contract above; see [`clients/examples/ai-adapters/`](examples/ai-adapters).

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
