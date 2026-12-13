# Read snapshots and read-your-writes tokens

Native document writes can opt in to `return_read_token: true`. A successful
write returns a `read_token`; pass that object unchanged as `read_after` in a
subsequent POST search of the same namespace:

```json
{"documents":[{"id":"a","fields":[{"name":"text","field_type":"Text","value":"hello"}]}],"return_read_token":true}
```

Send that body to `POST /v1/namespaces/docs/documents`. Then send this body to
`POST /v1/namespaces/docs/search`, replacing the example token with the returned
object (including its tenant-qualified namespace):

```json
{"query_text":"hello","read_after":{"version":1,"namespace":"tenant/docs","manifest_version":0,"wal_origin":"writer-origin","wal_sequence":1}}
```

The server pins the manifest and, when necessary, its matching immutable WAL
tail. The view must cover the token's manifest version and WAL position in the
correct writer origin. Published checkpoints can satisfy the token without
fetching a tail. An unpublished native write can be covered by the writer's
applied frontier and tail. A cached tail is reused only with a matching
fingerprint and fresh coverage proof. Each shard view retains its original
manifest Arc so concurrent publication does not change that view.

## Guarantees and limits

- A token is a **lower bound**, not an exact snapshot handle. Reads can include
  later changes, including updates or deletes of the document just written.
  This is not a linearizable read of the latest write, time travel, or an atomic
  cross-shard snapshot. Tokens do not retain historical data.
- Issuance currently requires native document writes to a local, unsharded,
  WAL-enabled writer. Routing/forwarding, rendezvous placement, query-only
  nodes and split WAL-indexer ingest are rejected before mutation. `/replace`,
  delete and OpenSearch bulk do not issue tokens. No-op writes may omit one.
- Token reads work locally or on a query replica that can obtain the writer's
  tail. They cannot be combined with `consistency: "eventual"`, and are not
  supported in msearch items. Unsupported token versions and namespace
  mismatches return 400. Deleted namespace incarnations return 409, including
  after recreation under the same name.
- Unavailable coverage returns 503; it never returns an older publication
  fallback. Acquisition retries use the existing publication-wait budget;
  network timeouts can add to request latency. Retry the same token after
  publication or recovery. Missing namespaces can return 404.
- Tokens preserve the configured WAL durability guarantee; they do not upgrade
  local WAL durability to replicated durability. Sequence numbers are scoped
  to WAL origin. Replay counters are never relabeled as another origin's proof.
  Recovered writes conservatively require published checkpoint coverage.
- Tokens are not credentials. Normal tenant authentication and document access
  controls still apply. Clients must preserve the unsigned 64-bit integers
  exactly when storing and returning tokens.

## Compatibility and verification

Requests without the new fields retain existing behavior, including legacy
strong-read publication fallback. There is no persisted manifest, WAL or
segment format change. The internal tail response adds an optional coverage
map. An older writer without that map cannot certify unpublished token coverage;
its published checkpoint can still satisfy a token. Upgrade readers before
using tokens; older readers may ignore unknown JSON fields and therefore must
not receive token-dependent requests. Client SDK convenience methods are not
added in this first slice; use native HTTP JSON.

Tests cover origin collisions, in-flight exclusion, cached tails, publication,
namespace recreation, invalid combinations and older-writer fail-closed
behavior. This is a consistency foundation, not a claimed query-speed
improvement. Assess latency separately for published-token reads and tail-token
reads; record tail fetches, acquisition failures and p50/p95/p99 alongside
throughput under concurrent writes, flushes and compaction.
