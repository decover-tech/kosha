# @decover/kosha

TypeScript client for [Kosha](https://github.com/decover-tech/kosha)'s `/v1`
HTTP API. Server-side JavaScript only (Node 22.12+, Bun, Deno): API keys are
secrets, so do not ship them to a browser.

- ESM, zero runtime dependencies, typed from the checked-in OpenAPI document
  (`api/openapi/v1/kosha.openapi.json`).
- Retries with backoff on `429`/`503`, honouring `retry_after_ms` and
  `Retry-After` ([the shared policy](../conformance/RETRY.md)).
- `searchAll`: every hit of a search, paged with `search_after`.
- `bulkIndex`: batching by count and bytes, bounded concurrency, per-batch
  failures.

## Compatibility & Versioning

| SDK | Status | API | kosha-server | Runtime |
|---|---|---|---|---|
| 0.2.x | GA | `/v1` | any server with `/v1`; error codes and `retryable` need API contract 0.10.0 or later (#350) | Node 22.12+, Bun, Deno |

Older servers still work: errors without a `code` surface as `code:
"unknown"` (or the tenant-limit `reason`), and retries fall back to the
status rules in `RETRY.md`.

### SemVer & stability guarantees

- Follows [Semantic Versioning](https://semver.org/): within a release line (`0.2.x` -> `0.x` GA, and `1.x` onward), patch releases contain only bug fixes and minor releases are strictly additive across the public exports in `clients/SDK.md`.
- Unknown fields and error codes added by newer `/v1` servers are tolerated without breaking older SDK releases (pinned by `clients/conformance/cases/compat.json`).
- Breaking changes require a major version bump and at least 90 days' deprecation notice in `CHANGELOG.md`.

## Install

```sh
npm install @decover/kosha
```

## Use

```ts
import { F, Kosha } from "@decover/kosha";

// baseUrl defaults to $KOSHA_HOST, apiKey to $KOSHA_API_KEY.
const kosha = new Kosha();
const docs = kosha.namespace("docs", { types: { status: "keyword" } }); // sends nothing
await docs.create(); // repeatable

await docs.upsert([
  { id: "1", title: "breach of contract", status: "open", year: 2024 },
  { id: "2", title: "merger antitrust review", status: "closed", year: 2023 },
]);
await docs.update({ id: "1", year: 2025 }); // merge; other fields kept

const { hits, total, totalExact, diagnostics } = await docs.search("breach", {
  filter: F.allOf(F.eq("status", "open"), F.range("year", { gte: 2020 })),
  limit: 10,
});
for (const h of hits) console.log(h.id, h.score, h.document.title);

await docs.get("2");               // the document, or undefined
await docs.count(F.eq("status", "open")); // { count, exact }
await docs.delete(["2"]);
```

Documents are plain objects with an `id`; the value decides the stored type
(string: text, number, boolean, `Date`, numeric array of 8+: vector, other
arrays and objects: keyword JSON) unless `types` declares it. The whole
contract, shared with Python and Go, is [SDK.md](../SDK.md). Also:
`semanticSearch`, `hybridSearch`, `aggregate`, `iterate`, `searchMany`,
`bulkUpsert`, `createBranch` / `listBranches` / `deleteBranch`.

### The wire-level handle: `ns.native`

`docs.native` takes the wire's field arrays and snake_case bodies exactly as in
the OpenAPI document (`upsert`, `merge`, `search`, `searchAll`, `bulkIndex`,
...), and `kosha.request()` reaches any route. The examples below use it.

### Every hit: `searchAll`

```ts
for await (const hit of docs.native.searchAll({ query_text: "", filter: { term: { tag: "a" } }, sort: [{ tag: { order: "asc" } }] }, { pageSize: 500 })) {
  console.log(hit.doc_id);
}
```

The sort always ends in an `_id` tie-break (added when missing; the default
sort is `_id` ascending). The cursor for the next page is built from the
last hit: `_id` is its id, `_score` its score, any other key its stored
value (for a list value, the element the server sorted by: the smallest
ascending, the largest descending), so **sort fields must be stored**
(`stored: true`); searchAll adds the sort fields to `source_includes` when
you set it and removes them from `source_excludes`. A document that
exists and is unchanged for the whole iteration is yielded exactly once, in
sort order; this is not a snapshot. `from`, `search_after`, `rerank` and kNN
or hybrid bodies are rejected with `KoshaConfigError`.

### Many documents: `bulkIndex`

```ts
const result = await docs.native.bulkIndex(generateDocs(), { maxDocsPerBatch: 500, maxBytesPerBatch: 8 << 20, concurrency: 2 });
// { indexed, batches, failures: [{ batchIndex, ids, error }] }
```

`documents` may be any iterable or async iterable. A batch closes at
`maxDocsPerBatch` documents, or before its request body (the JSON sent,
envelope included) would pass `maxBytesPerBatch` bytes, so the cap can be a
tenant's `max_body_bytes`;
one larger document is sent alone and the server's verdict reported. Each
batch goes through the retry policy. A document whose id is in a batch still
in flight waits for it, and within a batch the last occurrence of an id
wins. With `onError: "stop"` (the default) the first failed batch stops
dispatching, in-flight batches finish, and a `BulkError` carrying the
partial `result` is thrown; `onError: "continue"` returns failures in the
result. `bulkIndex` never flushes.

### Errors

Every failure is a `KoshaError`:

| field | |
|---|---|
| `status` | HTTP status; 0 when no response arrived |
| `code` | the server's error code (docs/api/errors.md), else `"unknown"`; branch on this |
| `retryable`, `retryAfterMs` | the server's verdict and requested delay |
| `requestId` | quote it in bug reports |
| `attempts` | attempts made before giving up |

Subclasses: `KoshaConnectionError`, `KoshaTimeoutError`, `KoshaConfigError`
(nothing was sent) and `BulkError`.

### Retries and options

Defaults: 3 attempts in total, 250 ms backoff base, 8 s cap, server delays
honoured up to 30 s, 60 s total budget, 30 s per-attempt timeout. Override
per client (`new Kosha({ retry: { maxAttempts: 5 }, timeoutMs })`) or per call
(`{ signal, timeoutMs, maxAttempts, retryNonIdempotent, headers }`). A
timed-out namespace create or schema put is not replayed unless you pass
`retryNonIdempotent: true`.

`kosha.request(method, path, body)` reaches any `/v1` route without a typed
method through the same retry and error handling.

## Develop

```sh
npm ci
npm run gen        # regenerate src/generated/schema.ts (or `make clients-gen`)
npm run typecheck && npm test && npm run build
```

The shared conformance suite (`../conformance`) runs with
`npm run test:conformance` against a live server; see its README.

## Releasing

Pushing a `clients/typescript/vX.Y.Z` tag runs `.github/workflows/release-clients.yml`,
which publishes `@decover/kosha@X.Y.Z` with provenance. Steady state uses
npm trusted publishing (OIDC), so no token is stored.

The first publish needs one manual pass, because npm lets a trusted
publisher be configured only on a package that already exists
(ADR-351 open question 5):

1. Secure the `@decover` scope on npmjs.com (organization owned by the
   maintainers, 2FA required).
2. Create a granular access token that can publish `@decover/kosha` only,
   with a short expiry, and store it as the `NPM_TOKEN` secret of the
   `npm` environment in the GitHub repository.
3. Push the `clients/typescript/v0.2.0` tag. The job falls back to the token.
4. On npmjs.com, add the trusted publisher: repository `decover-tech/kosha`,
   workflow `release-clients.yml`, environment `npm`.
5. Revoke the token and delete the `NPM_TOKEN` secret. Later tags publish on
   OIDC alone.

Remaining work: steps 1-5 are done by a maintainer outside the repository
and have not been done yet. Whether npm still requires the package to exist
before a trusted publisher can be added has not been re-checked; if it no
longer does, skip steps 2, 3 and 5 and configure the publisher before the
first tag.
