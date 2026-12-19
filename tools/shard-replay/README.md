# Shard replay for Kosha

Run exact lexical top-K queries on a frozen, fully hydrated snapshot. This opt-in research tool runs outside the serving API. It makes no changes to the writer, query server, deployed namespace or live routing. Use one tenant and one already authorized corpus per snapshot. No authorization layer, concurrent writes, ACL resolution, synonyms, aggregations, sparse or dense vector retrieval, or document hydration is provided. Output contains IDs. Keep all inputs, hosts and outputs inside the authorized environment.

For a single-process comparison of the existing BM25 scorer with bit-sliced
term blocks, see the [paired replay and isolated Kubernetes Job](PACKED.md).
That mode emits aggregate timings and keeps result IDs inside the worker.

## Build and verify

From the Kosha repository root with Python 3.10+, Rust and Cargo dependencies installed, run the following. Use a high file descriptor limit for hundreds of segments. All commands use new output paths.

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

Each input line contains text, optional k (1–1000) and optionally one string term filter. The coordinator sends one batched request per worker per phase over persistent pipes or SSH. A balanced hash maps shard numbers to stable slots. Keep host ordering fixed. The next slot holds backups. Cache misses gather namespace BM25 statistics before scoring. A bounded 256-entry cache is scoped to this snapshot. The coordinator validates shard coverage, totals, IDs and score bits before merging. A disconnected worker's shards retry once within the original deadline. A missing backup, invalid response, expired deadline or parity mismatch stops replay. Restart to restore primary placement. The SSH coordinator processes one query at a time and opens no listening ports.

## Four-node latency experiment

Use `network.py` to compare a merged search on node 0 against four workers with stable ownership. Node 0 runs the coordinator and one worker. Each worker searches its two shards sequentially. The coordinator dispatches to all workers concurrently and combines exact totals and globally scored top-ten hits. A missing worker, incomplete response or difference in ordered IDs, score bits or totals stops the run. This benchmark has no failover.

### Local correctness check

With the release example built as above, run `python3 tools/shard-replay/test_network.py "$w" -v`. The test uses OpenSSL, Python with TLS 1.3 and loopback TCP ports 18434–18436.

For the full synthetic run use a private temporary directory outside the checkout. The example uses one host and includes loopback and serialization costs.

```bash
p="$PWD/tools/shard-replay"
w="$PWD/target/release/examples/shard_worker"
d=$(mktemp -d)
(
  set -e
  cd "$d"
  ln -s "$w" shard_worker
  python3 "$p/snapshot.py" build "$w" view --shards 8 --blocks 2 --docs 200
  bash "$p/issue-replay-certs.sh"
  for i in 1 2 3; do python3 "$p/network.py" "$i" 127.0.0.1 & done
  python3 "$p/network.py" 0 127.0.0.1 127.0.0.1 127.0.0.1 --synthetic >metrics.log
  wait
  grep '^PASS ' metrics.log
)
```

### Private nodes

1. Use a fresh directory on each node with the same worker revision as `./shard_worker`. Stage an immutable eight-shard snapshot from `snapshot.py` under `view/`. Node 0 needs all shards. Copy the same snapshot.json to every peer along with at least its assigned directories under view/lab. Node 1 needs shards 0 and 2, node 2 needs 4 and 5, and node 3 needs 3 and 6. Node 0 owns 1 and 7. Each host verifies the file checksums before timing. Allow time for reading the full snapshot.
2. On a trusted controller run `bash "$p/issue-replay-certs.sh"` once outside the checkout. This generates a private one-day CA and four role-specific certificates and discards the CA signing key. Securely provision each node with keys/ca.crt, keys/N.crt and only its own keys/N.key. Restrict inbound TCP port 18433 + N to the coordinator. Use trusted isolated machines. Keep stderr private. Destroy the temporary keys and scratch data after the experiment.
3. On each peer run `python3 "$p/network.py" N PRIVATE_BIND_IP` using its node number and private IPv4 address. Then run `python3 "$p/network.py" 0 PEER1_IP PEER2_IP PEER3_IP` on the coordinator. For snapshots created by the synthetic builder add `--synthetic` to the coordinator. The default terms are generic lexical examples. At least five terms must have hits.
4. Expect six PASS lines. For each budget, ten warm-ups precede 200 repeats and 100 searches that refresh global BM25 statistics. The latter add a network round trip with readers still warm. The benchmark shuffles each round and alternates arm order per term. The reference always uses eight search threads and 28 GiB of reader cache. The first distributed arm shares the same aggregate limits across four processes. The second gives each worker eight threads and 28 GiB. OS page cache and hardware remain separate.
5. The first latency triple is the merged p50/p95/p99 in milliseconds, followed by the distributed triple. Each verified pair contains term index, merged milliseconds and distributed milliseconds. Reader opens cover scoring only. The transport measure includes encoding and RPC overhead outside each remote worker call. This measures single-request lexical latency, excluding document bodies, startup, cold storage reads and API overhead.
