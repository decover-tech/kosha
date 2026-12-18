# Measuring vector span persistence and eviction

A missing repeat read can come from two different events. The node may have used the bytes without ever writing them to disk, or it may have evicted the file after writing it. These two local experiments isolate those events. Both controls are off by default. No storage changes are needed.

Run from the repository root on a local disk with at least 1 GiB of free space and enough memory for a 512 MiB queue.

```sh
cargo test --locked -p kosha-server --features s3,postgres --bin kosha-server -- vector_pressure --ignored --nocapture --test-threads=1
```

## Write pressure

Start with 512 queued 1 MiB spans. Release four or eight writers, submit eight more windows of 32 spans each and let the real queue drain. The test verifies the missing byte count from the cache index after all request holds are gone. There is no eviction limit in this experiment. The first 512 MiB are intentionally queued before the writers start.

Medians of three runs on an Apple M3 Pro, debug build, local filesystem. Submit measures the eight windows together. Drain is measured from releasing the workers until the queue is empty. The filesystem may still have dirty pages. Values vary with concurrent work.

| Writers | Wait per dispatch | Submit | Drain | Missing from 256 MiB |
| --- | --- | --- | --- | --- |
| 4 | 0 ms | 23 ms | 263 ms | 156 MiB |
| 8 | 0 ms | 25 ms | 276 ms | 153 MiB |
| 4 | 5 ms | 66 ms | 465 ms | 37 MiB |
| 8 | 5 ms | 87 ms | 426 ms | 28 MiB |

The eight-writer change alone gave little benefit. Waiting for capacity admitted more bytes at the cost of submission time. Neither median reached the 90% reduction target. The configured sleep allowance is shared by a vector dispatch and its retries. Scheduling and lock reacquisition can take longer. Multiple dispatches in one request can accumulate waits. Required headers and lexical reads keep their current behavior.

## Repeated ranges under pressure

When a span overflows twice, the writer remembers a weak reference to the
latest request hold. As a write finishes, the queue can admit live repeats
before new traffic claims the freed space. Alternate completions allow fresh
traffic through while the queue stays busy. Existing jobs retain FIFO order.
A repeat becomes available for future fetch planning once the file lands.
If the hold expires before admission, the writer discards its reference.

The queue keeps at most 4,096 retry candidates and lazily allocates 65,536
fingerprint slots (512 KiB) on overflow. The fingerprint covers the namespace,
segment, file and exact byte range. Collisions can affect priority. Reads and
writes always use the full key. Overlapping ranges with different boundaries
will generally miss this optimization. The one-pass experiment above has no
repeated ranges and measures only the wait policy.

Run the two focused regressions with the same Cargo command above, replacing
`vector_pressure --ignored --nocapture --test-threads=1` with
`repeatedly_dropped_ranges` and then `repeat_overflow_stops_refetching`.
The second uses a counting object store and checks that the third request
makes zero GETs after the first two overflow and the writer drains.

## Eviction

Use the real disk cache and eviction code with sparse files at scaled capacities. Touch 16 segments three times, insert 48 MiB from a second namespace and check which of 48 MiB of reused data would need refetching. A 4 MiB lexical file from another tenant stays cached in every run. The separate 128 MiB control fits the complete fixture and loses no data.

| At 64 MiB, lost hot bytes | Existing classes | Plus exact sidecar hints | Individual key reads |
| --- | --- | --- | --- |
| Legacy | 39 MiB | 39 MiB | 36 MiB |
| SIEVE | 16 MiB | 38 MiB | 0 MiB |
| S3-FIFO | 16 MiB | 3 MiB | 0 MiB |

Class hints miss exact sidecars outside the page. The new file hint covers all cached spans in each sidecar, including 8 MiB of unused ranges here. **SIEVE regressed** when almost every old entry got a second chance. Individual key reads are a diagnostic upper bound on read information. They use Cache::get, which also touches legacy LRU. The optional trace field exact_sidecars carries the segment directories for the file hints. The Python simulator can replay these at file granularity with --span-files sum.

## Isolated validation

Keep the candidate budget, disk and query mix fixed. Alternate baseline and candidate order. Compare the 512 MiB queue with four and eight writers, then test KOSHA_VECTOR_WRITE_WAIT_MS independently. Compare S3-FIFO with and without KOSHA_CACHE_HINT_EXACT_SIDECARS before trying a larger disk. Record actual S3 bytes, queue waits, drops, inline writes, device latency, CPU, memory pressure and grouped p95 for both tenants. Test repeat traffic and lexical searches under real eviction. A local synthetic win alone does not justify changing the defaults.
