# Shared cold-read planning

A cold query still follows its dependencies: load metadata, identify scoring
ranges, score candidates, and only then materialize the selected documents.
Within each ready range batch, dictionary blocks, postings, vectors, rescoring
vectors and document records now use `cold_read_plan::RangeReadPlan`.

The planner groups requests by logical object path, deduplicates identical and
contained reads, and coalesces nearby/overlapping ranges up to the caller's
existing cap. Each physical read records the logical consumers it satisfies.
Successful bytes are persisted once; failures reach every dependent consumer
without losing overload/error types. Atomic spans remain intact because the
sparse cache requires one cached span to contain each logical read. A single
atomic span larger than the merge cap is not split; existing byte admission
still applies.

Whole-file hydration—including filter columns and legacy scoring files—uses
`WholeFileReadPlan` to deduplicate paths before leases and byte-budget batching.
Duplicate size projections retain their maximum. Whole-file and range cache
semantics remain distinct, and each modality still decides which files it needs.
The change does not fetch documents before top-k selection or add speculative
reads across stage boundaries.

## Bounds, caching and failures

- Ordinary S3 range batches create at most the configured number of fetch
  tasks, replenishing the queue as each completes. Results remain input-aligned,
  including after a task fails. Existing query/process byte admission remains
  in effect. Returned bytes still accumulate for the batch; this is not a new
  streaming memory bound.
- The dictionary-to-postings pipeline retains its per-segment tasks and shared
  GET semaphore. Its dependency overlap is preserved; this change does not
  bound that pipeline's total number of segment tasks.
- Header probes may return short data at EOF, but callers must parse/validate
  it before persistence. Ordinary data spans require their exact planned length.
  Invalid ranges and inconsistent response counts fail closed.
- Cache holds and queued span writes remain alive until consumers finish.
  Warm repeats issue no new reads when the required spans are cached.
- Admission shedding cannot trigger larger whole-file fallbacks or background
  promotion, including when several logical consumers share a segment. Other
  fallback policies remain modality-specific: exact vector rescoring and lexical
  tails never turn a failed range into a whole-file download.

There is no API, manifest or segment-format migration, and existing read-mode,
coalescing, promotion and hydration-budget configuration continues to apply.

## Verification and performance claims

A deterministic mixed postings/documents/vectors test reduces five logical
reads totaling 42 bytes to three physical reads totaling 28 bytes while retaining
all consumers. A generated coverage oracle checks plans across 128 workloads.
Additional tests cover caps, invalid offsets, EOF probes, missing responses,
shared failures, byte counts, cache reuse, overload and bounded task creation.
Existing filter/aggregation/sort tests verify that shared planning preserves
selective hydration and its deferred reads.

These are mechanism-level checks, not a measured end-to-end speedup. Compare
cold-query latency, remote GETs/bytes, peak memory and result equivalence on the
same corpus/cache state before making a production latency claim. The nightly
benchmark workflow can provide measurements after deployment, but its standard
warm protocol does not by itself measure first-touch cold reads.
