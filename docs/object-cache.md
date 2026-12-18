# Shared search object cache

This experimental option lets a query engine keep a hot dictionary block by evicting a cold vector posting, or vice versa. Evicting objects can free enough memory to admit the next search while keeping segment readers open. It changes RAM retention only. S3, the local span cache, the segment format and the query API are unchanged.

## Enable on one query node

For example, the following setting gives the pool 512 MiB per Searcher.

```sh
export KOSHA_OBJECT_CACHE_MAX_BYTES=536870912
```

Restart the node with the setting. Unset it and restart to restore the original caches. An invalid value currently falls back to the original caches. Zero bypasses retention for enrolled objects. No files need conversion or deletion.

Choose a pool size that leaves room under the existing live-memory watermark for readers, reservations and other caches. The pool charges the same tenant ledger. The configured size is a ceiling on estimated bytes, not a reservation or process RSS limit. Allow additional headroom for query scratch space, miss histories, index overhead, allocator fragmentation and file pages.

| Enrolled value | Cache key within its reader | Optional additional limit |
| --- | --- | --- |
| Decoded prefix dictionary block | Block ordinal | `KOSHA_DICT_BLOCK_CACHE_MAX_BYTES` per dictionary |
| Blocked term scoring view with skip table and encoded span | Term ordinal | `KOSHA_POSTINGS_CACHE_MAX_BYTES` per scoring cache |
| Decoded single-vector posting in its native representation | Column slot and posting ordinal | `KOSHA_VECTOR_POSTINGS_CACHE_MAX_BYTES` across the pool |

A setting in the last column only limits the pool if explicitly supplied. Zero disables the corresponding kind. Original defaults still apply outside the pool. Full text decodes, late-interaction postings, filters, document bodies, bloom filters and standalone readers keep their existing paths. In an embedding that creates multiple Searchers, each has a separate pool. Size the sum accordingly, including any standalone vector cache.

## Retention and reclamation

Every typed store gets a unique owner ID, including on reopen. A second miss in the bounded history makes a value eligible for retention. A hit clones the existing Arc and sets a reference bit. A single ordered index supports lookup, owner cleanup and a rotating CLOCK hand. Each sweep examines up to 4,096 entries. Referenced entries get a second chance. Entries with active leases are skipped.

A fill must fit both its optional local ceiling and the shared ceiling. Ordinary replacement protects other tenants' weighted shares and floors. The query ledger also checks available headroom including current reservations. Under pressure a concurrent fill can bypass the cache. A bypass returns the decoded value to the caller. It does not turn a read error into an empty result.

When a search would otherwise have to close idle readers for admission, the engine first tries releasing objects. Unrestricted reclamation starts with tenants over their weighted share of current object bytes. Restricted reclamation considers only the caller's objects. The existing segment eviction policy handles any remaining shortfall. Removing a reader unlinks its keys. A surviving Arc keeps its charge until the last reference drops.

## Evaluate a canary

Replay the same BM25, kNN and mixed requests on a baseline and a canary. Disable the result cache, keep the live-memory watermark and concurrency fixed and compare at matched RSS. Switch between text-heavy and vector-heavy traffic. Include a scan from another tenant. Measure p99, throughput, admission timeouts, segment reopens, CPU and RSS. Repeat separately with warm local storage and cold S3.

The [metrics](metrics.md) include `kosha_object_cache_live_bytes` and `kosha_object_cache_bypasses_total`. The first overlaps existing posting gauges and includes still-leased retired values. Do not sum these gauges. Use the existing posting hit, miss and eviction counters to compare traffic. A high bypass rate merits checking ledger headroom, explicit class limits and concurrent fill pressure.

The current implementation uses one shared index lock and serializes publication. Benchmark contention and memory savings before a broad rollout. No throughput or capacity improvement is assumed.
