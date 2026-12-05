# Bulk-load reproduction bench (#785)

Reproduces a backfill on a production-shaped cell: many writers, one namespace split across
16 of them, an S3 WAL with region-like S3 latency, the default flush settings, and compaction
on a separate indexer pod. It reports what an operator needs to see why a load is slow:
throughput over time, write latency, where the server spends each write's time, WAL group
sizes, flush and publication costs, segment growth, and ingest memory.

It is the baseline for the ingest work in #785; each change there is measured with it.

## Run

```sh
# 1. Stack: S3 server, Postgres, toxiproxy, ingest + query + indexer pods.
docker compose -f docker-compose.yml \
  -f scripts/integration/docker-compose.integration.yml \
  -f scripts/faults/docker-compose.faults.yml \
  -f scripts/bench/bulkload/docker-compose.bulkload.yml up --build -d
scripts/integration/wait_ready.sh 8080 8081 8082

# 2. Load for 5 minutes with 40 ms (+/- 10 ms) S3 latency.
python3 scripts/bench/bulkload/bulkload.py --duration 300 \
  --toxiproxy http://localhost:8474 --rss-container kosha-ingest \
  --out bulkload.json

# 3. Tear down (volumes too, so the next run starts empty).
docker compose -f docker-compose.yml \
  -f scripts/integration/docker-compose.integration.yml \
  -f scripts/faults/docker-compose.faults.yml \
  -f scripts/bench/bulkload/docker-compose.bulkload.yml down -v
```

`python3 scripts/bench/bulkload/bulkload.py --self-test` checks the script's own logic
without a stack.

## Sharded multi-pod run (8 shards on 2 ingest pods)

`docker-compose.bulkload.yml` starts two ingest pods (`kosha-ingest` on `:8080`
and `kosha-ingest-1` on `:8083`) with distinct `KOSHA_WAL_WRITER_ID` streams,
`KOSHA_INGEST_PLACEMENT=rendezvous`, and `KOSHA_WRITE_FORWARDING=on`:

```sh
scripts/integration/wait_ready.sh 8080 8081 8082 8083

# 1-pod baseline (8 shards -> single ingest pod)
python3 scripts/bench/bulkload/bulkload.py --duration 300 --shards 8 \
  --write-url http://localhost:8080 \
  --toxiproxy http://localhost:8474 --rss-container kosha-ingest \
  --out bulkload-8s-1pod.json

# 2-pod sharded run (8 shards across 2 ingest pods, client-routed or forwarded)
python3 scripts/bench/bulkload/bulkload.py --duration 300 --shards 8 \
  --write-url http://localhost:8080,http://localhost:8083 \
  --toxiproxy http://localhost:8474 --rss-container kosha-ingest \
  --out bulkload-8s-2pod.json
```

Compare `hot_namespace.rows_per_second`, `hot_namespace.write_latency_ms.p50`,
and per-pod RSS against the Phase 2 exit gate (`>= 1.6x` throughput on 2 pods,
`< 1.3x` p50 latency, and `>= 1.5x` RSS headroom).

## Knobs

| Flag | Default | Meaning |
| --- | --- | --- |
| `--hot-workers` | 16 | Writers on the one hot namespace, each with its own id range |
| `--spread-workers` / `--namespaces` | 12 / 12 | Writers spread round-robin over other namespaces |
| `--batch` | 500 | Documents per request |
| `--dim` | 256 | Vector dimension; `0` writes text only. Production corpora use 1536, which makes the client heavier |
| `--s3-latency-ms` / `--s3-jitter-ms` | 40 / 10 | Delay added to every S3 response (needs `--toxiproxy`) |
| `--pg-latency-ms` | 1 | Delay added to Postgres responses |
| `--min-rows-per-s`, `--max-p50-ms`, `--max-segments-per-million` | off | Pass/fail thresholds; exit 1 when one fails |

Server settings come from `docker-compose.bulkload.yml`; change them there (for example
`KOSHA_FLUSH_THRESHOLD`, `KOSHA_WAL_STRIPES`) and recreate the ingest container to compare.

## Reading the report

- **`stage_mean_ms`** splits a write's server time (`kosha_write_stage_seconds`): `hydrate`
  and `publish` grow with the namespace's segment count, `lock_wait` with writers sharing a
  namespace, `wal_append` with S3 latency and WAL queueing, `flush` when writes cross the
  flush threshold.
- **`wal.records_per_group`** near 1 means concurrent writes are not sharing S3 PUTs.
- **`hot_namespace.segments_per_million_rows`** and `segments_max_over_time` show flush
  sprawl and whether compaction keeps up.
- **`client_cpu_cores`** close to the client machine's core count means the client, not the
  server, limited the run.

The numbers are for comparing builds and settings on one machine; a local stack is not a
production cell, so absolute throughput differs.
