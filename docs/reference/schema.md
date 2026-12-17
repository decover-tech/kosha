# Schema evolution

How field types change on a live namespace. Moved from the README.

## Schema evolution

A namespace schema (`POST /v1/namespaces/{ns}/schema`, or `schema` on `POST /v1/namespaces`) can
change while the namespace holds documents only in ways those documents can follow (#347). The
rules live in `kosha_core::schema_evolution` and are enforced by the writer for every route that
sets a schema, shards of a sharded namespace included. On a namespace without documents any valid
schema applies.

| Change | With documents |
| --- | --- |
| Add a field (any settings) | online |
| Remove a field from the schema | online: new segments use the defaults (a removed `indexed: false` field becomes indexed: see clearing `indexed: false`) |
| Change `type` or `stored` (declare, change or drop) | online, reported as `declarative_changed`: the engine does not read them, so documents keep the types they were sent with and are indexed and stored as before |
| Set `indexed: false` | online, reported as `indexing_changed`: segments written from then on (flushes and compactions) store the field without indexing it; segments already written keep what they indexed until compacted. While the schema says `indexed: false`, queries naming the field are a 400 |
| Clear `indexed: false` (or remove an `indexed: false` field) | online, reported as `indexing_changed`, but the field is **reindex-pending**: segments written before the change hold it store-only, so until compaction rewrites them a search, count, sort, aggregation (nested paths included), collapse, kNN filter or delete-by-query naming the field is a **409** `field_reindex_pending` instead of an answer that silently leaves their documents out. See [reindex-pending fields](#reindex-pending-fields) |
| Change `analyzer` / `stopwords` of a field, `default_analyzer`, `default_stopwords` | online, lazily: new segments use the new chain, existing segments answer with the chain their footer records until compaction re-analyzes them (`POST /v1/admin/compact-namespace` with `"mode": "full"`) or a reindex |
| Declare an `embedding` on a field holding no vectors | online |
| Drop a field's `embedding` | online: stored vectors stay, clients send vectors again |
| Change a field's embedding model or `dims` while it holds vectors | **reindex** (`embedding_change`) |
| Declare an `embedding` whose model differs from the model the field's stored vectors were embedded with (also after dropping the old declaration in an earlier request) | **reindex** (`embedding_change`) |
| Declare an `embedding` whose `dims` differ from the vectors the field holds | **reindex** (`vector_dims_change`) |

A refused change is a **409** with `{"error", "field", "rule", "reindex_required": true}` and
changes nothing; an invalid schema is still a 400. A successful response lists the online
`changes` (`field`, `change`, `effect`). Only the embedding rules can refuse a change: they are
judged against the models and dimensions the stored segments record, not only the previous
schema, and buffered documents are flushed before an embedding declaration changes so their
model is recorded first; removing a declaration and adding another one cannot get around them.

Analyzer changes stay online, unlike in Elasticsearch, because every segment records the chains
it was written with and queries are analyzed per segment ([Analyzers](features.md#analyzers)), so no
segment ever returns wrong hits; what changes is only when old documents pick up the new chain.

**Reindex path.** Create a new namespace with the new schema (`POST /v1/namespaces` with
`schema`), export the old one ([Exports](exports.md#exports)) and send its lines to the new namespace's
`/documents`, switch readers over, then delete the old namespace. A branch is no shortcut: it
shares the parent's segments, which keep their old settings.

### Reindex-pending fields

Turning indexing on for a field that was `indexed: false` (for example a store-only JSON container
later flipped to indexed for nested aggregations) cannot apply to the segments already written:
they hold the field's values only in their stored documents. The manifest records, per field, the
segments that still do (`reindex_pending`). Documents written after the change are indexed at once.

- Every request that would read the field's index from those segments answers **409** with code
  `field_reindex_pending`, `details.field` and `details.segments_pending`. It is not retryable on a
  timer: wait for the rewrite. Requests that do not name the field are unaffected.
- Compaction rewrites pending segments before any other merge, alone if need be, and every
  rewrite re-indexes the field from the stored documents under the current schema. The segment
  leaves the list in the same manifest publication that replaces it.
- `POST /v1/namespaces/{ns}/reindex` (admin scope, optional body `{"fields": [...], "async":
  true}`) starts that rewrite now instead of waiting for the scheduler; on a sharded namespace it
  runs on every shard. `GET /v1/namespaces/{ns}/stats` shows `reindex_pending` (segments per field)
  until none is left.
- Setting `indexed: false` again clears the field's pending segments.
- A manifest with pending segments requires manifest reader version 2: binaries from before this
  change refuse it rather than drop the list, so enable indexing on a field only once every pod
  runs a version that knows it.
