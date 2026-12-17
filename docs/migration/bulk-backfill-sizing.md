# Bulk-backfill sizing and tuning

How to pick between the HTTP path (`kosha migrate` writing `/v1` batches) and
the offline path (`kosha-build-segments` + import), and how to size batches,
workers, flushes and compaction for either. Back to the
[migration hub](README.md).

The numbers come from issue [#785](https://github.com/decover-tech/kosha/issues/785)
(a ~420-namespace, ~129M-row, ~171 GB Turbopuffer backfill with 1536-d vectors
on an S3 WAL, measured on v0.3.0) and the server's recommended bulk settings in
[configuration.md](../configuration.md#bulk-loads-on-an-s3-wal). Since then,
flushes and manifest publications moved to background workers and concurrent
writers share WAL PUTs, so treat the #785 rates as a floor. Measure on your own
data with a `--limit` run before committing to a plan.

## HTTP or offline?

| Situation | Path | Why |
| --- | --- | --- |
| Under ~1M rows per namespace | HTTP, CLI defaults (`--workers 4 --batch-size 250`) | Minutes at the defaults; no server tuning |
| 1M to ~10M rows per namespace, text or vectors up to ~768-d | HTTP, tuned (tables below) | Bulk flush settings keep the segment count flat; resumable with `--checkpoint-file` |
| More than ~10M rows in one namespace, or more than ~5M rows with 1024- to 1536-d vectors | Offline `kosha-build-segments` + import | Builds segments in parallel with no WAL round trip, flush or manifest publication per batch; time is roughly total build CPU ÷ cores |
| Many namespaces adding up to tens of millions of rows, each under ~10M | HTTP, tuned, several namespaces at once | Different namespaces commit on different WAL stripes in parallel |
| Source keeps changing during the backfill | Initial load either way, then HTTP delta passes (`--since-field`, LanceDB `--from-version`) or dual writes | The offline path is a snapshot |
| Rows need conditional or version-checked writes, or the namespace already has data | HTTP | Import replaces a namespace's manifest; conditions only exist on `/v1` writes |
| Kosha Cloud or no access to the segment bucket | HTTP | The offline import is an admin call that reads the operator's bucket |

Rules of thumb for the HTTP path on an S3 WAL (`KOSHA_WAL_MODE=s3`):

- An acknowledged write waits for the WAL group that carries it to be PUT to
  S3. In #785 that made every write take ~1 s (p50 940 ms; 92 ms with a
  local-disk WAL). Throughput is about `writers × batch_size ÷ write latency`:
  12 writers × 500 rows ÷ 1 s ≈ 6K rows/s, or ~50 minutes for a 17M-row
  namespace, **if** flushes and compaction keep up.
- With the trickle settings of the time (`KOSHA_FLUSH_THRESHOLD=1000`, the
  default until phase F raised it to 10,000, and
  `KOSHA_FLUSH_MAX_AGE_MS=1000`) the same load fell from ~8.4K to
  0.5K to 0.65K rows/s: a 6M-row namespace written by 16 workers reached 4,296
  segments in 15 minutes. Apply the server settings below before any
  multi-million-row load.

## Loader settings (`kosha migrate`)

| Flag | Default | Text documents | 384- to 768-d vectors | 1024- to 1536-d vectors |
| --- | --- | --- | --- | --- |
| `--batch-size` | 250 | 1,000 to 2,000 | 500 to 1,000 | 250 to 500 |
| `--max-batch-bytes` | 8 MiB | 8 MiB | 8 to 16 MiB | 16 MiB |
| `--workers` | 4 | 8 to 16 | 8 to 16 | 8 to 32 |
| `--page-size` / `--es-page-size` | connector default | 1,000 to 5,000 | 1,000 | 500 to 1,000 |
| `--partitions` (Turbopuffer) | 1 | = `--workers` for namespaces over ~1M rows | same | same |

- A 1536-d vector is ~15 to 20 KB of JSON, so 500 of them already fill 8 MiB.
  The batch is cut at whichever of `--batch-size` and `--max-batch-bytes` comes
  first; stay under the server's `KOSHA_MAX_BODY_BYTES` (64 MiB default) and
  any per-tenant `max_body_bytes`.
- `--workers` is the parallelism of reads and writes (and the slice count for
  Elasticsearch / OpenSearch). Several writers on one namespace share WAL PUTs,
  so going past 8 helps even for a single large namespace; the server's
  backpressure (429 with `Retry-After`) says when to stop adding.
- The writer retries 429, 503 and 5xx with backoff, honouring `Retry-After`,
  and the CLI pauses when the namespace's segment count reaches
  `--max-segments-before-throttle` (256). Rising `retries` in the summary or
  long pauses mean the server needs the settings below, not more workers.
- Always pass `--checkpoint-file` and `--dlq` for loads that take more than a
  few minutes; `--resume` skips completed partitions.
- For namespaces you expect to pass ~20M rows, set a shard count before the
  first write (`POST /v1/namespaces/{ns}/shards`, SDK `set_shards(n)`): each
  shard has its own flushes and compaction. See
  [Namespace sharding](../reference/features.md#namespace-sharding).

## Server settings during the load (ingest pod)

From [Bulk loads on an S3 WAL](../configuration.md#bulk-loads-on-an-s3-wal):

| Variable | Default | Bulk value | Effect |
| --- | --- | --- | --- |
| `KOSHA_FLUSH_THRESHOLD` | `10000` | `20000` to `50000` | Fewer, larger segments and fewer manifest publications |
| `KOSHA_FLUSH_BYTES` | 64 MiB | 64 MiB to 256 MiB | With large vectors the byte limit decides the segment size, not the document count |
| `KOSHA_FLUSH_MAX_AGE_MS` | `1000` | `5000` to `30000` | Stops the idle timer cutting a segment every second; writes are durable in the WAL either way |
| `KOSHA_WAL_STRIPES` | `1` | `4` to `8` | Namespaces on different stripes commit in parallel |
| `KOSHA_WAL_GROUP_COMMIT_MS` | `2` | `2` to `20` | More writers per S3 PUT once concurrency is seen |
| `KOSHA_FLUSH_WORKERS` | `4` | `4` to `8` | Flush and publish off the write path, several namespaces at once |
| `KOSHA_MAX_UNINDEXED_DOCS`, `KOSHA_MAX_UNINDEXED_BYTES` | 2 GiB bytes cap | leave set | The 429 backpressure that keeps a loader from outrunning flushes |

Memory: on 1536-d vectors #785 measured ingest memory at 1.9 → 11 GiB with the
defaults (1,000 / 1 s), a stable ~7 to 8 GiB with 5,000 / 5 s, and 19.9 GiB
with 20,000 / 30 s (before `KOSHA_FLUSH_BYTES` existed). With large vectors,
start at 5,000 / 5 s and raise the document threshold only as far as
`KOSHA_FLUSH_BYTES` and the pod's memory limit allow.

Compaction (indexer pod, or the ingest pod when `KOSHA_COMPACTION_ON_INGEST=true`):

| Variable | Default | During the load |
| --- | --- | --- |
| `KOSHA_COMPACTION_MAX_CONCURRENT` | `1` | `2` to `4`, or more indexer replicas |
| `KOSHA_COMPACTION_INTERVAL_MS` | `30000` | `5000` to `10000` |

The indexer HPA in `k8s/` scales on CPU, which does not see merge debt; scale
indexers by hand for the load. Restore the trickle defaults afterwards so small
writes become visible quickly again, and run
`POST /v1/admin/compact-namespace` (`"mode": "full"`, `"async": true`) on the
largest namespaces before cutting reads over.

### What to watch

- `kosha_namespace_segments_max` and per-namespace `segments` in
  `GET /v1/stats`: a steady climb means flushes outpace compaction. Raise the
  flush thresholds or add compaction capacity.
- `kosha_write_stage_seconds{stage="wal_append"}`: time spent waiting for the
  WAL PUT. `kosha_wal_group_records_total / kosha_wal_groups_total{outcome="ok"}`:
  writes sharing one PUT.
- The CLI summary: docs/s, `retries`, and DLQ count. See
  [metrics.md](../metrics.md#writes).

## Offline build and attach

`kosha-build-segments` uses the server's own segment writer, so its output is
the same format a flush produces. It reads `--input-format parquet|arrow|jsonl|csv|lancedb`
from a local path, glob, `s3://` or `gs://` URI with the same mapping flags as
`kosha migrate` (`--id-column`, `--keyword-field`, `--vector-column`,
`--rename`, `--include`, `--exclude`, `--schema`, `--emit-schema`).

| Flag | Default | Recommendation |
| --- | --- | --- |
| `--docs-per-segment` | 50,000 | 50,000 to 200,000 for text; 25,000 to 50,000 for 1536-d vectors (each segment's vectors are held while it builds) |
| `--threads` | 0 (all cores) | One segment builds per thread; leave at 0 on a dedicated machine |
| `--out-dir` | required | Local NVMe with room for the whole output |
| `--vector-quantization` | server env | `i8` for large vector corpora if the server uses it too |

1. Build:

   ```bash
   kosha-build-segments \
     --input-format parquet --input-uri 's3://exports/products/' \
     --namespace products --id-column doc_id \
     --keyword-field category,sku --vector-column emb \
     --emit-schema ./products-schema.json \
     --out-dir /mnt/nvme/kosha-segments --docs-per-segment 50000
   ```

   Segments land in `/mnt/nvme/kosha-segments/products/<segment-id>/`.

2. Upload them under the namespace's storage prefix in the server's segment
   bucket: `s3://$KOSHA_S3_BUCKET/${KOSHA_S3_PREFIX}<tenant>/<namespace>/`. The
   tenant is the API key's tenant (`default` for a single-key self-hosted
   server).

   ```bash
   aws s3 sync /mnt/nvme/kosha-segments/products/ \
     "s3://$KOSHA_S3_BUCKET/${KOSHA_S3_PREFIX}default/products/"
   ```

3. Attach with an admin key (the server needs the `s3` feature). The
   namespace is the storage name including the tenant:

   ```bash
   kosha --api-key "$KOSHA_ADMIN_API_KEY" import -n default/products --source s3
   # or
   curl -X POST "$KOSHA_HOST/v1/admin/import-namespace" \
     -H "Authorization: Bearer $KOSHA_ADMIN_API_KEY" -H "Content-Type: application/json" \
     -d '{"namespace": "default/products"}'
   ```

   The server lists the prefix, reads every segment footer and publishes a
   manifest. It refuses (409) a namespace that already has segments unless
   `"overwrite": true` (`--overwrite`), which replaces its manifest.

4. The imported segments already carry their field types, so search works
   right away. Apply the emitted schema (`POST /v1/namespaces/products/schema`
   with the contents of `products-schema.json`) so the delta writes that follow
   use the same types, then run
   [`kosha migrate verify`](verify-and-cutover.md) and catch up anything written
   to the source since the export with an HTTP delta pass.
