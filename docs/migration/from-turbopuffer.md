# Migrating from Turbopuffer to Kosha

This guide walks through migrating data, schemas, and application traffic from
Turbopuffer to Kosha with minimal downtime:

1. **Backfill & schema migration** via `kosha migrate --from turbopuffer`
   (namespace enumeration, schema/FTS/vector translation, parallel ID-range
   partitions, resumable checkpoints, and incremental catch-up).
2. **Drop-in client adapter** in Python (`kosha_client.compat.turbopuffer`) and
   TypeScript (`@decover/kosha/compat/turbopuffer`), so applications can switch
   by swapping only the client layer.
3. **Traffic replay verification** via [`scripts/turbopuffer_replay/replay.py`](../../scripts/turbopuffer_replay/replay.py)
   before cutover.

---

## 1. Prerequisites and credentials

Export credentials for both Turbopuffer and Kosha:

```bash
export TURBOPUFFER_API_KEY=tpuf_...
export KOSHA_HOST=https://kosha.example.com
export KOSHA_API_KEY=sk-...
```

If your Turbopuffer deployment uses a regional endpoint (for example
`https://gcp-us-central1.turbopuffer.com` or `https://aws-us-east-1.turbopuffer.com`),
pass it with `--uri`. Otherwise `kosha migrate --from turbopuffer` defaults to
`https://api.turbopuffer.com`.

---

## 2. Dry run and schema inspection

Inspect namespace metadata, partition count, inferred Kosha schema, and any
compatibility warnings before writing anything:

```bash
kosha migrate \
  --from turbopuffer \
  --uri https://api.turbopuffer.com \
  --source-namespace docs-prod \
  --namespace docs-prod \
  --dry-run \
  --emit-schema docs-prod.schema.json
```

To inspect multiple namespaces matching a prefix (`GET /v1/namespaces?prefix=...`):

```bash
kosha migrate \
  --from turbopuffer \
  --uri https://api.turbopuffer.com \
  --prefix prod- \
  --dry-run
```

### Schema translation rules

`kosha migrate --from turbopuffer` reads `GET /v1/namespaces/{ns}/metadata`
(falling back to `GET /v1/namespaces/{ns}/schema`) and maps attributes as
follows:

| Turbopuffer attribute | Kosha field type | Notes |
| --- | --- | --- |
| `string` / `[]string` with `full_text_search` | `Text` | Builds a validated Kosha analyzer chain from `tokenizer`, `language`, `stemming`, `remove_stopwords` / `stopwords`, `ascii_folding`, and `max_token_length`. |
| `string` / `[]string` without `full_text_search` | `Keyword` | Exact-match filterable attribute. When `filterable: false`, sets `indexed: false` and `honours_indexed: true`. |
| `int`, `uint`, `i64`, `u64`, `[]int`, `[]uint` | `Integer` | |
| `float`, `f32`, `f64`, `[]float` | `Float` | |
| `bool`, `[]bool` | `Boolean` | |
| `uuid`, `[]uuid` | `Uuid` | |
| `datetime`, `[]datetime` | `Date` | |
| `[N]f32`, `[N]f16`, `vector` | `Vector` | Records `vector_dims[field] = N`. `cosine_distance` maps natively; `euclidean_squared` emits a warning to verify ranking or normalize vectors. |
| `id` | `Keyword` | Stored as a `Keyword` field in addition to Kosha's document ID so Turbopuffer `id` filters and deletes work through the compat adapter. |

#### Full-text search (`full_text_search`) mapping

| Turbopuffer setting | Kosha analyzer equivalent |
| --- | --- |
| `tokenizer: "word_v1" \| "word_v2" \| "word_v3"` | `standard@2` |
| `tokenizer: "word_v0"` | `standard` |
| `tokenizer: "whitespace" \| "pre_tokenized_array"` | `whitespace` (+ `lowercase` unless `case_sensitive: true`) |
| `tokenizer: "cjk"` | `cjk` |
| `ascii_folding: true` / `remove_diacritics: true` | `asciifolding` |
| `remove_stopwords: true` | `stop` (English) or `stop_<language>` for supported languages |
| `stopwords: [...]` | `stop` with field-level `stopwords` override |
| `stemming: true` | `stem` (English) or `stem_<language>` for supported languages |
| `max_token_length: N` | `max_token_length:N` |

Any unsupported language, tokenizer, or `case_sensitive: true` on `standard@2`
emits an explicit warning during `--dry-run`.

---

## 3. Full backfill (single or multi-namespace)

### Single namespace with parallel partitions and checkpoint/resume

For large namespaces, split the ID space into parallel partitions with
`--partitions` and persist progress with `--checkpoint-file`:

```bash
kosha migrate \
  --from turbopuffer \
  --uri https://api.turbopuffer.com \
  --source-namespace docs-prod \
  --namespace docs-prod \
  --partitions 8 \
  --workers 8 \
  --page-size 1000 \
  --batch-size 250 \
  --checkpoint-file ./docs-prod.ckpt.json \
  --dlq ./docs-prod.dlq.jsonl
```

If the run is interrupted, resume from the checkpoint without re-reading
completed partitions:

```bash
kosha migrate \
  --from turbopuffer \
  --uri https://api.turbopuffer.com \
  --source-namespace docs-prod \
  --namespace docs-prod \
  --partitions 8 \
  --workers 8 \
  --checkpoint-file ./docs-prod.ckpt.json \
  --resume
```

### Multi-namespace migration

Migrate every Turbopuffer namespace matching `--prefix` into Kosha (optionally
adding a target prefix with `--namespace-prefix`):

```bash
kosha migrate \
  --from turbopuffer \
  --uri https://api.turbopuffer.com \
  --prefix prod- \
  --namespace-prefix migrated- \
  --partitions 4 \
  --workers 4 \
  --checkpoint-file ./prod.ckpt.json
```

### Key Turbopuffer migration flags

| Flag | Default | Description |
| --- | --- | --- |
| `--uri` | `https://api.turbopuffer.com` | Turbopuffer API base URL |
| `--tpuf-api-key` | `$TURBOPUFFER_API_KEY` | Turbopuffer Bearer token |
| `--prefix` | none | Prefix filter for `GET /v1/namespaces?prefix=...` |
| `--source-namespace` (`--tpuf-namespace`) | none | Explicit source namespace(s) (repeatable or comma-separated) |
| `--namespace-prefix` | `""` | Prefix prepended to target Kosha namespaces in multi-namespace runs |
| `--partitions` | `1` | Parallel ID-range partitions per namespace |
| `--page-size` | `1000` | Rows per query page |
| `--tpuf-mode` | `auto` | `auto` (export when single-partition without watermark, else query), `export`, or `query` |
| `--since-field` / `--since-value` | none | Watermark filter (`[field, "Gte", value]`) for incremental catch-up |
| `--checkpoint-file` / `--resume` | none | Persist and resume per-partition progress |
| `--dlq` | none | Write malformed/rejected records to a JSONL dead-letter file |

---

## 4. Incremental catch-up for live cutovers

While your application is still writing to Turbopuffer, run periodic catch-up
passes using a monotonic attribute (such as `updated_at` or `version`) with
`--since-field`, `--since-value`, and `--allow-extra`:

```bash
kosha migrate \
  --from turbopuffer \
  --uri https://api.turbopuffer.com \
  --source-namespace docs-prod \
  --namespace docs-prod \
  --since-field updated_at \
  --since-value 2026-12-01T00:00:00Z \
  --allow-extra
```

Writes are idempotent upserts by document ID. Note that hard deletes in
Turbopuffer are not reflected by `--since-field` unless you track tombstones or
enable dual-writes before cutover.

---

## 5. Swap to the drop-in client adapter

Once data is in Kosha, swap your Turbopuffer client for Kosha's supported
compatibility adapter. Both adapters fail fast on any unmapped construct
(`Unsupported` in Python, `UnsupportedError` in TypeScript).

### Python (`kosha_client.compat.turbopuffer`)

```python
# Before (Turbopuffer):
# import turbopuffer
# tpuf = turbopuffer.Turbopuffer(api_key=os.environ["TURBOPUFFER_API_KEY"])

# After (Kosha drop-in adapter):
from kosha_client.compat.turbopuffer import TurbopufferClient

tpuf = TurbopufferClient(
    host=os.environ["KOSHA_HOST"],
    api_key=os.environ["KOSHA_API_KEY"],
)

ns = tpuf.namespace(
    "docs-prod",
    schema={
        "title": "Text",
        "body": "Text",
        "category": "Keyword",
        "price": "Integer",
        "vector": "Vector",
    },
)

# Row or columnar writes, patches, conditional writes, and deletes
ns.write(
    upsert_rows=[{"id": "1", "title": "Indemnity clause", "category": "contracts", "price": 50, "vector": [0.1, 0.2]}],
    upsert_condition=["price", "Lt", ["$ref_new", "price"]],
)
ns.write(upsert_columns={"id": ["2"], "title": ["Amendment"], "category": ["contracts"], "price": [75]})
ns.write(patch_rows=[{"id": "2", "price": 80}])
ns.write(deletes=["old-id"], delete_by_filter=["category", "Eq", "archived"])

# Ranked, hybrid, vector, filter, and aggregation queries
res = ns.query(
    rank_by=["Sum", [["Product", [2.0, ["title", "BM25", "indemnity"]]], ["body", "BM25", "indemnity"]]],
    filters=["And", [["category", "Eq", "contracts"], ["price", "Lte", 100]]],
    top_k=10,
    include_attributes=["title", "category", "price"],
)

# Batched multi-query (/msearch) and cache warmup (/hint_cache_warm)
batch = ns.multi_query([
    {"rank_by": ["vector", "ANN", [0.1, 0.2]], "top_k": 5},
    {"aggregate_by": {"n": ["Count"]}, "group_by": ["category"]},
])
ns.hint_cache_warm()
```

### TypeScript (`@decover/kosha/compat/turbopuffer`)

```ts
import { TurbopufferClient } from "@decover/kosha/compat/turbopuffer";

const tpuf = new TurbopufferClient({
  baseUrl: process.env.KOSHA_HOST,
  apiKey: process.env.KOSHA_API_KEY,
});

const ns = tpuf.namespace("docs-prod", {
  title: "Text",
  body: "Text",
  category: "Keyword",
  price: "Integer",
  vector: "Vector",
});

await ns.write({
  upsert_columns: {
    id: ["1", "2"],
    title: ["Indemnity clause", "Amendment"],
    category: ["contracts", "contracts"],
    price: [50, 75],
  },
});

const res = await ns.query({
  rank_by: ["title", "BM25", "indemnity"],
  filters: ["category", "Eq", "contracts"],
  top_k: 10,
  include_attributes: ["title", "price"],
});

const batch = await ns.multiQuery([
  { rank_by: ["vector", "ANN", [0.1, 0.2]], top_k: 5 },
  { aggregate_by: { n: ["Count"] }, group_by: ["category"] },
]);

await ns.hintCacheWarm();
```

### Supported adapter surface

| Construct | Supported |
| --- | --- |
| `upsert_rows`, `upsert_columns`, `patch_rows`, `patch_columns` | Yes (`POST .../documents`, `POST .../replace`) |
| `upsert_condition`, `patch_condition` (`["id", "Eq", null]`, `[attr, "Lt"\|"Lte"\|"Eq", ["$ref_new", attr]]`) | Yes |
| `deletes`, `delete_by_filter` | Yes (`POST .../delete`) |
| `rank_by` (`BM25`, `ANN`, `Sum`, `Max`, `Product`, filter clauses, `asc` / `desc`) | Yes |
| `filters` (`Eq`, `NotEq`, `In`, `NotIn`, `Lt`, `Lte`, `Gt`, `Gte`, `And`, `Or`, `Not`, `ContainsAllTokens`, `ContainsAnyToken`, `ContainsTokenSequence`) | Yes |
| `aggregate_by: {name: ["Count"]}`, single-attribute `group_by` | Yes |
| `include_attributes` (`true`, `false`, `string[]`), `include_vectors` | Yes |
| `multi_query` / `multiQuery` | Yes (`POST .../msearch`) |
| `hint_cache_warm` / `hintCacheWarm` | Yes (`POST .../hint_cache_warm`) |
| Unmapped operators, non-Count `aggregate_by`, multi-attribute `group_by`, non-cosine `distance_metric` | Fails fast (`Unsupported` / `UnsupportedError`) |

---

## 6. Replay verification

Before switching production traffic, capture a representative sample of
Turbopuffer traffic (writes, queries, and multi-queries with Turbopuffer's
responses) into a private JSONL recording and run the replay acceptance gate:

```bash
python3 scripts/turbopuffer_replay/replay.py \
  --kosha "$KOSHA_HOST" \
  --api-key "$KOSHA_API_KEY" \
  --recording /private/app.jsonl \
  --schema /private/schema.json \
  --namespace-prefix replay- \
  --report /private/report.json
```

The replay gate checks:

- **BM25, composite `Sum`/`Max`, token filters, attribute sort**: identical ID
  ordering within `--score-tolerance` (default 1% relative for score ties).
- **`Count` and grouped `Count`**: exact equality.
- **kNN (`ANN`)**: tie-tolerant recall@10 >= `--knn-recall` (default `0.95`).
- **Conditional writes & `msearch`**: HTTP 200 and matching `applied`/`skipped`
  statuses.

See [`scripts/turbopuffer_replay/README.md`](../../scripts/turbopuffer_replay/README.md)
for the recording format and options.

---

## 7. Cutover checklist

- [ ] `--dry-run` completed with zero unexpected schema/FTS/metric warnings.
- [ ] Full backfill completed with verified document counts (`Verify: ... (OK)`)
  and empty DLQ (or all DLQ entries triaged).
- [ ] Replay gate (`scripts/turbopuffer_replay/replay.py`) passes on recorded
  production traffic.
- [ ] Application dual-writes (or final `--since-field` catch-up) completed.
- [ ] `hint_cache_warm()` called on hot namespaces before shifting read traffic.
- [ ] Canary read traffic switched to Kosha via `kosha_client.compat.turbopuffer`
  or `@decover/kosha/compat/turbopuffer`; latency, error rate, and recall
  monitored.
- [ ] Full read/write cutover complete; Turbopuffer namespaces retained as
  fallback until burn-in window closes.
