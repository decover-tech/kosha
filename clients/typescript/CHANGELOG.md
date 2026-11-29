# Changelog

## [0.2.0]

- `kosha.namespace(name, { types, consistency })` returns an immutable
  ordinary-document `Namespace` (`clients/SDK.md`, #591-#596): `upsert`, `update`,
  `bulkUpsert`, `get`, `delete`, `deleteWhere`, `search`, `semanticSearch`,
  `hybridSearch`, `count`, `aggregate`, `iterate`, `searchMany`, branch helpers.
- Normalized results with `totalExact` and every server diagnostic; `F` filter and
  aggregation builders.
- `new Kosha()` rejects unknown options and non-http(s) URLs.
- Breaking: the wire-level handle is `NativeNamespace`, reached as `ns.native`.

## [0.1.0]

First public preview (#351).

- `Kosha` client for the `/v1` API: namespaces (create, list, delete), and per
  namespace `putSchema`, `getSchema`, `upsert`, `merge`, `search`, `exists`,
  `deleteByQuery`, `flush`, `stats`; `request()` for any other route.
- Types generated from `api/openapi/v1/kosha.openapi.json`.
- Retries under the shared policy (clients/conformance/RETRY.md).
- `searchAll` (`search_after` pagination) and `bulkIndex`.
- Typed errors: `KoshaError` and subclasses.
