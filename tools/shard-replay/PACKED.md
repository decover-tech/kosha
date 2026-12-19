# Paired BM25 replay on a production snapshot

Use this experiment to answer how much time a resident bit-sliced index saves on
broad lexical searches. Run one job on an isolated node pool, with a private,
frozen copy of one authorized namespace. It never receives live traffic.
The existing server binary, storage format, and deployment overlays stay unchanged.

## Check locally with synthetic data

From the repository root, run the following with Python 3.10+ and Rust.

```sh
cargo build --release --locked -p kosha-query --features shard-replay --example shard_worker
p=tools/shard-replay
w=target/release/examples/shard_worker
python3 -B "$p/test_packed.py" "$w" -v
d=$(mktemp -d)
python3 -B "$p/snapshot.py" build "$w" "$d/snapshot" --shards 4 --blocks 8 --docs 4097
python3 -B "$p/packed.py" "$w" "$d/snapshot" "$p/packed-cases.jsonl" --rounds 20
```

For a container smoke test, use the same synthetic snapshot. The image build also runs
the worker tests. The Dockerfile copies only repository sources and fixed test files.

```sh
docker build -f "$p/packed.Dockerfile" -t kosha-packed:check .
docker run --rm --network=none --read-only --cap-drop=ALL --cpus=2 \
  --mount "type=bind,src=$d/snapshot,dst=/snapshot,readonly" \
  kosha-packed:check /snapshot /replay/packed-cases.jsonl --rounds 20
```

## Prepare a private run

1. Keep the input, image and output within the authorized environment. Build
   the image for the worker node architecture and publish it to the private
   registry using your normal release process. Record the exact image digest.
   The default build supports the default analyzers. Exclude CJK-dependent
   snapshots unless you build and validate a matching analyzer configuration.
2. Use the [snapshot import or export procedure](README.md#use-existing-indexes-without-ingesting-original-files)
   on a trusted point-in-time export. A flat export needs at least two segments.
   Use a single schema, inline tombstones and no external segment references.
   Keep the snapshot immutable. A checksum detects drift. Verify the source separately.
   Never mount a running pod's data directory. The worker has no tenant or ACL
   enforcement. Only include data that every operator of this replay may access.
3. Stage the sealed `snapshot/` directory and `queries.jsonl` at the root of a
   private input PVC, readable by UID 65532. Use a representative approved
   query sample. Never commit production data, identifiers, query text or logs.
   Keep the representative sample separate from a stress set of broad queries.
   These examples only illustrate the accepted JSONL shape.

```jsonl
{"text":"order payment","operator":"or","k":10,"exact_total_hits":false,"total_hits_cap":10000}
{"text":"order appeal","operator":"and","k":60,"filter":{"term":{"team":"blue"}}}
```

Each line needs `text` and `operator`. Defaults are top 10, capped counts at
10,000 and no filter. Only one exact string keyword filter is supported.
Use plain lexical cases that match indexed terms. The runner rejects extra keys,
duplicate keys and cases without a packed comparison. Keep an inventory of
excluded or unsupported traffic when interpreting the result. No conversion of
arbitrary API bodies, vector, phrase, aggregation or hybrid traffic is provided.

## Run once on the production cluster

The template is outside the serving overlays. Use a dedicated namespace with
no cloud role, no injected sidecars, network-policy enforcement and placement
on isolated capacity. The job disables service-account tokens, requests two CPUs
and 6 GiB, has no retries, expires after an hour and mounts only the input PVC
read-only. A network policy denies ingress and egress. Use a dedicated policy
scope without other policies granting access to the job.

Set `CONTEXT`, `REPLAY_NS`, `INPUT_PVC` and `IMAGE` in the operator shell. Use
a private image reference pinned by digest. Adjust both cache limits and pod
resources in a private copy for large snapshots. Leave headroom for decoded
postings during construction, worker scratch space and the filesystem cache.
The column limit covers retained backing arrays and bounds. It excludes map
overhead and temporary allocations. The container memory limit covers the pod's
single worker container.

```sh
p=tools/shard-replay
: "${CONTEXT:?}" "${REPLAY_NS:?}" "${INPUT_PVC:?}" "${IMAGE:?}"
printf '%s\n' "$IMAGE" | grep -Eq '^[a-zA-Z0-9._:/-]+@sha256:[0-9a-f]{64}$' || exit 1
printf '%s\n' "$INPUT_PVC" | grep -Eq '^[a-z0-9][a-z0-9.-]*$' || exit 1
rendered=$(mktemp)
sed -e "s|REPLAY_IMAGE_DIGEST|$IMAGE|" -e "s|REPLAY_INPUT_PVC|$INPUT_PVC|" \
  "$p/packed-job.yaml" > "$rendered"
replay_kubectl() { kubectl --context "$CONTEXT" --namespace "$REPLAY_NS" "$@"; }
replay_kubectl create --dry-run=server -f "$rendered"
```

After checking the rendered resources, use a fresh namespace or remove a prior
completed run first. Create the policy before the Job. Stop if either fails.

```sh
sed '/^---$/,$d' "$rendered" | replay_kubectl create -f - || exit 1
sed '1,/^---$/d' "$rendered" | replay_kubectl create -f - || exit 1
replay_kubectl wait --for=condition=complete --timeout=61m job/packed-bm25-replay
replay_kubectl logs job/packed-bm25-replay
```

To stop early or clean up after collecting the report, delete the Job before
the policy. The input PVC is managed separately.

```sh
replay_kubectl delete job packed-bm25-replay --ignore-not-found --cascade=foreground --wait &&
  replay_kubectl delete networkpolicy packed-bm25-isolation --ignore-not-found
```

## Interpret the result

* The worker alternates baseline-first and packed-first for each case over
  an even number of measured rounds after one unmeasured pass. Both arms use
  the same Searcher, reader cache, Rayon pool and merged namespace statistics.
  No response cache is involved. Ordered IDs, f64 score bits, hit counts and
  count relations must agree for every pair, including warmup.
* The candidate replaces the eligible combined-field BM25 WAND step with
  [128-document bit planes](../../docs/packed-index.md), sparse offsets and
  exact overflow frequencies. It intersects or unions masks, applies the
  engine's filter and tombstone predicate, counts matches, and skips scoring
  only when a range's ceiling is strictly below the top-K threshold. Other
  search stages are shared. A case must visit at least one packed segment.
* One JSON report gives p50/p95/p99 in microseconds for search wall time
  (`elapsed_us`) and the scoring phase (`score_us`). It includes groups by
  operator, filter, count mode and whether hits reached 10,000. `lower-cap`
  means a smaller capped count leaves that distinction unknown.
  `median_paired_speedup` is the median baseline/packed time ratio per pair.
  Values below one indicate regressions. Inspect counts, broad and selective
  cases separately, pruned blocks and memory. Tail percentiles from small
  groups are unstable. Repeated cases measure timing variation.
* The snapshot is checked before and after. Any failed check, time limit,
  packed budget exhaustion, measured reader open or new column aborts the run.
  No speedup is reported on failure. For a warm-cache failure, use a larger
  cache or smaller private snapshot and run both arms again. Worker diagnostics
  are suppressed to keep private data out of job logs.
* This measures single-request warm engine latency with IDs-only results.
  Snapshot verification, column construction, HTTP, live concurrency,
  multi-search batching, cold object storage and full result hydration are
  outside the timers. A measured gain is evidence for a later serving canary.
