# Importing Parquet, Arrow, JSONL and CSV

Load exported files into Kosha with `kosha migrate --from parquet|arrow|jsonl|csv`
over HTTP `/v1`, or build segments offline with `kosha-build-segments` for very
large corpora. This is also the path for any engine without a dedicated
connector: export to Parquet or JSONL, then import. Back to the
[migration hub](README.md).

## Sources

| `--from` | Files matched under `--uri` | Parallelism and checkpoint unit |
| --- | --- | --- |
| `parquet` | `*.parquet`, `*.pq` | one partition per row group |
| `arrow` | Arrow IPC file or stream | one partition per file |
| `jsonl` | one JSON object per line (NDJSON) | one partition per file |
| `csv` | header row plus rows; `--csv-delimiter '\t'` for TSV | one partition per file |

`--uri` takes a file, a directory, a glob (`'./exports/*.parquet'`, quoted so the
shell does not expand it), or an object-store prefix:

- `s3://bucket/prefix/`: credentials and region from the standard AWS
  environment (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, ...);
  set `AWS_ENDPOINT_URL` for MinIO or another S3-compatible store.
- `gs://bucket/prefix/`: credentials from the standard Google environment
  (`GOOGLE_APPLICATION_CREDENTIALS` / `GOOGLE_SERVICE_ACCOUNT`).

## 1. Dry run and schema

```bash
export KOSHA_HOST=https://kosha.example.com KOSHA_API_KEY=sk-...

kosha migrate --from parquet --uri './exports/*.parquet' -n products \
  --id-column doc_id --keyword-field category,sku \
  --dry-run --emit-schema products-schema.json
```

The dry run prints the partitions, estimated rows and bytes, and the field
mapping, and warns about anything it cannot map exactly (for example a
variable-length float list mapped to `Vector`). Edit the emitted
`NamespaceSchema` if needed and pass it back with `--schema products-schema.json`.

| Source type | Kosha type |
| --- | --- |
| string (`Utf8`, `LargeUtf8`, JSON string) | `Text`, or `Keyword` with `--keyword-field` |
| integers | `Integer` |
| floats, decimals | `Float` |
| boolean | `Boolean` |
| `Date32`, `Date64`, `Timestamp`, ISO 8601 strings | `Date` |
| fixed-size or float list | `Vector` (force with `--vector-field col` or `col:metric`) |
| struct, nested object, other list | `Keyword` holding JSON |

Shape the import with `--rename old=new`, `--include a,b`, `--exclude c`, and
`--id-column` (default `id`). Rows without an id go to the dead-letter file.

## 2. Smoke test, then the full import

```bash
# 1,000 rows into a scratch namespace
kosha migrate --from parquet --uri './exports/*.parquet' -n products-smoke \
  --id-column doc_id --keyword-field category,sku --limit 1000

# Full, resumable import
kosha migrate --from parquet --uri 's3://exports/products/' -n products \
  --id-column doc_id --keyword-field category,sku \
  --workers 8 --batch-size 500 \
  --checkpoint-file ./products.ckpt.json --dlq ./products.dlq.jsonl

# After an interruption: completed partitions are skipped
kosha migrate --from parquet --uri 's3://exports/products/' -n products \
  --id-column doc_id --keyword-field category,sku \
  --checkpoint-file ./products.ckpt.json --resume
```

At the end the CLI compares the namespace's document count with the rows it
wrote (`Verify: Kosha has N docs (OK)`; skip with `--no-verify`, or accept a
namespace that already held documents with `--allow-extra`). Exit codes: `0`
success, `2` finished with rows in the DLQ, `1` failed or the count check did
not match.

JSONL and CSV take the same flags:

```bash
kosha migrate --from jsonl --uri ./exports/products.jsonl -n products \
  --id-column doc_id --keyword-field category --vector-field emb
kosha migrate --from csv --uri ./exports/products.csv -n products \
  --id-column doc_id --keyword-field category
```

## 3. Verify

```bash
kosha migrate verify --from parquet --uri './exports/*.parquet' -n products \
  --id-column doc_id --keyword-field category,sku \
  --sample 200 --report-md verify.md
```

Level 1 compares counts and field types, Level 2 diffs sampled documents and
vectors, and `--queries` / `--debug-recall` add query replay and kNN recall.
See [Verify and cut over](verify-and-cutover.md).

## 4. Offline fast path for tens of millions of rows

`kosha-build-segments` reads the same formats and flags, builds immutable
segments on the local machine in parallel (no server, no WAL), and the result
is attached to a namespace with one admin call. Use it when the
[sizing guide](bulk-backfill-sizing.md#http-or-offline) points you there.

```bash
kosha-build-segments \
  --input-format parquet --input-uri 's3://exports/products/' \
  --namespace products --id-column doc_id \
  --keyword-field category,sku --vector-column emb \
  --emit-schema ./products-schema.json \
  --out-dir /mnt/nvme/kosha-segments \
  --docs-per-segment 50000 --threads 16
```

Then upload and attach; [bulk-backfill sizing](bulk-backfill-sizing.md#offline-build-and-attach)
has the exact object-storage layout and the import call.
