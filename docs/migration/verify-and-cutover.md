# Verifying Migrations and Running Zero-Downtime Cutovers

Before flipping production search traffic to Kosha, run `kosha migrate verify`
as a release/CI gate and use the SDK dual-write and shadow-read helpers to
validate live traffic with zero downtime.

## 1. Progressive Verification with `kosha migrate verify`

`kosha migrate verify` validates a target Kosha namespace against an
Elasticsearch/OpenSearch cluster, a Turbopuffer recording, or a
Parquet/Arrow/JSONL/CSV/LanceDB fixture across three progressive levels:

| Level | Flag | What it validates |
| --- | --- | --- |
| **Level 1: Count & Schema** | Always on | Total document count parity (`--max-doc-diff`, `--allow-extra`), expected fields, field types (catches mistyped `Keyword` vs `Text`), and vector dimensions. |
| **Level 2: Sampled Document Fidelity** | `--sample N` | Fetches `N` random or stratified (`--stratify-field`) doc IDs from both source and Kosha; diffs scalars, order-insensitive array membership, normalized UTC dates, and vector L2/cosine equivalence (`--vector-cosine-min`, `--vector-l2-max`). |
| **Level 3: Query Replay & Recall Gate** | `--queries <jsonl>` and/or `--debug-recall` | Replays captured queries (native, ES/OpenSearch, or Turbopuffer format) and reports BM25/hybrid top-k overlap, NDCG@k, tie-tolerant rank diffs, kNN recall@k, `_debug/recall` ANN vs exact recall, score correlation, filter/aggregation exact parity, and p50/p95/p99 latency. |

### Examples

Verify against a live Elasticsearch / OpenSearch cluster with all three levels
and emit CI/PR reports:

```bash
kosha migrate verify \
  --from elasticsearch \
  --uri https://es.example.com:9200 \
  --index products \
  --source-auth "ApiKey $ES_API_KEY" \
  -n products \
  --sample 100 \
  --stratify-field category \
  --queries queries.jsonl \
  --debug-recall \
  --min-recall 0.95 \
  --min-overlap 0.90 \
  --max-doc-diff 0 \
  --report-json verify-report.json \
  --report-md verify-report.md
```

Verify against a Turbopuffer recording (`scripts/turbopuffer_replay` format):

```bash
kosha migrate verify \
  --from turbopuffer \
  --uri recording.jsonl \
  --schema schema.json \
  -n tpuf-products \
  --sample 50 \
  --debug-recall \
  --report-md cutover-report.md
```

Verify against a LanceDB / Parquet fixture:

```bash
kosha migrate verify \
  --from lancedb \
  --uri ./exports/products.parquet \
  --keyword-field sku,category \
  -n products \
  --sample 50 \
  --queries queries.jsonl \
  --debug-recall
```

### CI Gate Exit Codes & Reports

- Exit `0`: all enabled levels passed their configured thresholds.
- Exit `1`: one or more checks failed; stdout lists each failure and diff.
- `--report-json <PATH>`: machine-readable `VerifyReport` JSON.
- `--report-md <PATH>`: Markdown summary table, latency comparison, and sampled
  document diffs suitable for posting on a cutover PR or GitHub Actions step summary.

## 2. Zero-Downtime Cutover Pattern (Dual-Write + Async Shadow-Read)

Recommended sequence for zero-downtime migration:

1. **Backfill** historical data with `kosha migrate` (or offline segment build).
2. **Enable dual-writes** in `shadow` mode so every new write/delete goes to the
   legacy engine synchronously and mirrors to Kosha best-effort (never failing
   user writes if Kosha has an error).
3. **Run `kosha migrate verify`** (Levels 1–3) until the CI gate passes.
4. **Enable async shadow reads** (`sample_rate=0.1` → `1.0`) to observe live
   top-k overlap and latency deltas in production.
5. **Flip `mode` to `primary_kosha`** (optionally keeping reverse dual-writes
   for instant rollback), then decommission the legacy cluster.

### Python SDK (`kosha_client`)

```python
from kosha_client import CutoverMode, DualWriter, Kosha, ShadowReader

kosha_ns = Kosha().namespace("products")

writer = DualWriter(
    primary_upsert=lambda docs: legacy_index_bulk(docs),
    kosha_upsert=lambda docs: kosha_ns.upsert(docs),
    primary_delete=lambda ids: legacy_delete(ids),
    kosha_delete=lambda ids: kosha_ns.delete(ids),
    mode=CutoverMode.SHADOW,
    async_secondary=True,
    on_error=lambda op, exc: logger.warning("kosha shadow %s failed: %s", op, exc),
)

reader = ShadowReader(
    primary_read=lambda q: legacy_search(q),
    kosha_read=lambda q: kosha_ns.search(q, limit=10),
    mode=CutoverMode.SHADOW,
    sample_rate=0.25,
    top_k=10,
    on_comparison=lambda c: metrics.observe_overlap(c.operation, c.top_k_overlap),
)

# Application code calls writer.upsert(...) and reader.read(query).
# For asyncio services, use AsyncShadowReader.
```

### TypeScript SDK (`@decover/kosha`)

```ts
import { DualWriter, Kosha, ShadowReader } from "@decover/kosha";

const koshaNs = new Kosha().namespace("products");

const writer = new DualWriter({
  primaryUpsert: (docs) => legacyBulkUpsert(docs),
  koshaUpsert: (docs) => koshaNs.upsert(docs),
  primaryDelete: (ids) => legacyDelete(ids),
  koshaDelete: (ids) => koshaNs.delete(ids),
  mode: "shadow",
  asyncSecondary: true,
  onError: (op, err) => console.warn(`kosha shadow ${op} failed`, err),
});

const reader = new ShadowReader({
  primaryRead: (q: string) => legacySearch(q),
  koshaRead: (q: string) => koshaNs.search(q, { limit: 10 }),
  mode: "shadow",
  sampleRate: 0.25,
  topK: 10,
  onComparison: (c) => recordOverlap(c.operation, c.topKOverlap, c.shadowLatencyMs),
});
```
