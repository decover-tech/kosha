# Shard replay for Kosha

Run exact lexical top-K queries on a frozen, fully hydrated snapshot. This opt-in research tool runs outside the serving API. It makes no changes to the writer, query server, deployed namespace or live routing. Use one tenant and one already authorized corpus per snapshot. No authorization layer, concurrent writes, ACL resolution, synonyms, aggregations, sparse or dense vector retrieval, or document hydration is provided. Output contains IDs. Keep all inputs, hosts and outputs inside the authorized environment.

## Build and verify

From the Kosha repository root at b92e6a0266573095184887902f172225c8beff2e with Python 3.10+, Rust and Cargo dependencies installed, after applying the patch, run the following. Use a high file descriptor limit for hundreds of segments. All commands use new output paths.

```bash
export CARGO_PROFILE_RELEASE_LTO=false CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 CARGO_PROFILE_RELEASE_DEBUG=0
cargo build --release --locked -p kosha-query --features shard-replay --example shard_worker
p=tools/shard-replay
w=target/release/examples/shard_worker
python3 "$p/test_replay.py" "$w" -v
d=$(mktemp -d)
python3 "$p/snapshot.py" build "$w" "$d/base" --shards 8 --blocks 97 --docs 1280
python3 "$p/snapshot.py" compact "$w" "$d/small" --source "$d/base" --blocks 16
python3 "$p/validate.py" "$w" "$d/base" "$d/small" "$d/timings.csv"
echo '{"text":"payment order","k":10,"filter":{"term":{"team":"blue"}}}' | python3 "$p/replay.py" "$w" "$d/small" --check
```

The test builds 993,280 synthetic rows, 8 shards × 97 segments, then uses Indexer::compact_planned on a private copy to reach 16 segments per shard. Validation checks the original and compacted results against a single merged reference across 10 test cases. Use representative queries and independently validate against the actual application before drawing conclusions. Replace --check with --reference to run just the local merged path. Without either option the coordinator uses the stable workers only.

## Use existing indexes without ingesting original files

* For independent physical shards, provide a frozen export directory containing exactly the expected _shard-0000 through _shard-NNNN subdirectories. Each holds a Kosha manifest.json and every referenced immutable segment directory. Run `python3 "$p/snapshot.py" import "$w" "$d/base" --source /path/to/export --shards 8`. This copies the active segment files.
* For a flat namespace provide its directory with manifest.json and segment directories. Run `python3 "$p/snapshot.py" export "$w" "$d/base" --source /path/to/flat --shards 4`. It balances whole segments by row count and copies their files unchanged. These are read partitions only. They cannot be registered with a hash-routed writer.
* Only use a consistent point-in-time export with a single analyzer configuration, globally unique live IDs and fully materialized inline tombstones. External deletion vectors, branches with shared segments, empty shards and pending reindex operations are rejected. Never remove deletion metadata to bypass validation. Restore from the authoritative control store with all deletes applied before export. The tool does not fetch an export from production.
* Compaction is optional. It rewrites local segments from their stored contents. Allow space for a full copy and merged output. It refuses tombstones, explicit time fields, groups over 32 inputs, and groups above the supplied --cap in bytes (default and maximum 5 GiB). Only use independent, plain lexical segments for this experiment. A failed merge leaves no published destination. The source is unchanged. The result is an offline snapshot, never a replacement control-store manifest.

## Multiple machines

Stage the same scripts, same revision of the worker built for each host, and sealed snapshot under identical absolute paths. Use trusted SSH aliases with known host keys and batch authentication. Run `python3 "$p/replay.py" "$w" "$d/base" --hosts query-a query-b query-c query-d --check < queries.jsonl`. Without --check only snapshot.json is required on the coordinator. Each host needs its assigned primary and backup shards. A full copy everywhere is sufficient. At startup each process hashes its assigned manifests and active files against the snapshot catalog. This reads the data and warms the OS cache. Protect snapshots against modification throughout the session. Do not use this startup procedure to measure cold reads.

Each input line contains text, optional k (1–1000) and optionally one string term filter. The coordinator sends one batched request per worker per phase over persistent pipes or SSH. A balanced hash maps shard numbers to stable slots. Keep host ordering fixed. The next slot holds backups. Cache misses gather namespace BM25 statistics before scoring. A bounded 256-entry cache is scoped to this snapshot. The coordinator validates shard coverage, totals, IDs and score bits before merging. A disconnected worker's shards retry once within the original deadline. A missing backup, invalid response, expired deadline or parity mismatch stops replay. Restart to restore primary placement. This tool processes one query at a time and does not expose a network listener.
