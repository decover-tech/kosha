# Dashboard

`kosha-server` ships a small read-only web UI (#214). It is off by default.

    KOSHA_DASHBOARD=on

Then open `http://<host>:8080/dashboard`, paste an API key into the box at the top and press
**Use key**.

## Pages

- **Namespaces**: the key's tenant's namespaces with document count, segment count and manifest
  version (from `GET /v1/namespaces`).
- **Namespace detail**: `GET /v1/namespaces/{ns}/stats` laid out: totals, per-shard breakdown,
  branch lineage, manifest lag on a query pod (or unindexed writes on the ingest pod), and a
  sparkline of the last 200 searches' total latency on this pod with p50/p95/max. Searches where
  kNN degraded are marked in red.
- **Query console**: a JSON editor, prefilled with an example, that posts to
  `POST /v1/namespaces/{ns}/search`. It shows each hit's id, score and highlighted snippet, the
  timing breakdown, and a red banner when `knn_degraded_segments` is above 0 (a 200 that may be
  missing neighbors).

- **Usage**: the key's tenant's metered usage over the last 24 hours, 7 days or 30 days (from
  `GET /v1/usage`, #348): totals and a per-namespace table of queries, bytes queried, returned
  and written, documents and vector dimensions written, and the latest stored bytes and stored
  vector dimensions. Shows a notice when usage metering is off (`KOSHA_USAGE_METERING`).

There are no admin actions.

![Query console](images/dashboard-console.png)

![Namespace detail](images/dashboard-namespace.png)

With `knn_degraded_segments` above 0 (here a response rewritten in the browser to show the state):

![kNN degraded banner](images/dashboard-knn-degraded.png)

## Security model

- The HTML, CSS and JS are compiled into the binary (`crates/kosha-server/dashboard/`) and served
  without a key. They contain no data.
- Every data call is made by the browser to the ordinary API with the pasted key, sent as
  `Authorization: Bearer`. The page sees exactly what that key's tenant can see. It cannot reach
  admin routes unless you paste an admin key, and admin keys have no tenant namespaces to list.
- The key is kept in the tab's `sessionStorage`, so it is gone when the tab closes. **Forget**
  removes it.
- Dashboard responses carry `Content-Security-Policy: default-src 'self'; frame-ancestors 'none'`,
  `X-Frame-Options: DENY` and `X-Content-Type-Options: nosniff`. The page loads nothing from other
  origins and renders all server data as text.
- Serve it over HTTPS (your ingress) anywhere but localhost: the key travels in each request.

## What turning it on changes

Besides the `/dashboard` routes, two API additions are only active with `KOSHA_DASHBOARD=on`, so
API output is unchanged by default:

- `GET /v1/namespaces/{ns}/stats` gains `recent_queries`:

  ```json
  "recent_queries": {
    "capacity": 200, "count": 37, "degraded": 0,
    "p50_ms": 4.1, "p95_ms": 12.8, "max_ms": 40.2,
    "samples": [{"at_ms": 1763600000000, "total_ms": 4.1, "hydrate_ms": 0.2,
                 "score_ms": 2.9, "hits": 10, "degraded": false, "cached": false}]
  }
  ```

  Samples are oldest first. Each pod keeps its own rings in memory: the last 200
  `POST` searches per namespace, for at most 256 namespaces (the least recently searched is
  dropped). They are lost on restart. Behind a load balancer each request may land on a
  different pod.
- A search body with `"timings": true` gets a `timings` object back:
  `total_ms`, `hydrate_ms`, `queue_ms`, `admit_ms`, `bm25_stats_ms`, `score_ms`,
  `materialize_ms` and `cached` (served from the result cache, so no phase ran), plus what
  the search pulled from S3: `s3_rounds` (sequential round trips), `s3_bytes`, and
  `fully_cached`. `fully_cached` is `true` only when the search made no S3 request of any
  kind (scaffolding, postings, kNN `vector.idx` ranges, page documents), nothing it needed
  was missing or shed, and it did not degrade a kNN segment or fall back to per-segment BM25
  statistics; a result-cache hit is fully cached. It is Kosha's counterpart to turbopuffer's
  `cache_hit_ratio == 1.0`, which a hot benchmark polls for before measuring. The field is
  ignored when the dashboard is off. The phase and S3 numbers are also on slow searches'
  `search timing:` log line (`KOSHA_SLOW_SEARCH_LOG_MS`).

`GET /v1/namespaces` itself is always available.

## Aggregation timings

When a search executes aggregations, `timings.aggregations` breaks down work
already included in `score_ms` and `materialize_ms`. Do not add these values to
the total. Cached responses omit this breakdown.

| Field | What it measures |
| --- | --- |
| `collect_total_ms` | Sum of worker times spent collecting segment partials. Parallel execution can make this larger than elapsed time. |
| `merge_ms` | Elapsed time combining segment partials, including distinct counters. |
| `replay_ms` | Time evaluating children of globally selected terms buckets when the planner defers them. |
| `render_ms` | Time finishing buckets, planning hit sources and filling results. Excludes page fetches and HTTP serialization. |
| `top_hits_fetch_ms` | Time materializing stored hit sources and applying source filters. |
| `top_hits_fetched` | Number of stored hit sources requested. Nested hits already carry their elements and need no page fetch. |
| `summary_hits` | Segments answered from a previously computed overview without collecting matching rows again. |
| `summary_builds` | Segments that computed and retained a new summary. |
| `summary_bypasses` | Eligible segment computations returned directly because replay was deferred or a memory limit was reached. |

Slow search logs prefix timing and summary fields with `agg_` and preserve the
two `top_hits_` names. To compare the same distinct-document metric at the
root, under a filter, in a terms bucket and in a multi-facet overview, run
`cargo bench -p kosha-query --bench matter_facets -- --cardinality`.
This in-process benchmark uses synthetic data. It prints the actual and
reported totals because counts above the precision threshold use HyperLogLog.

The comparison uses the production v2 column layout and checks the whole
response against explicit count ordering, which bypasses overview summaries.
Run the benchmark without `--cardinality` to include nested Bates edges.

### Incremental overview summaries

For filtered, zero-hit searches with a root distinct count and grouped counts,
each reader can store one mergeable aggregation tree. The first request learns
the definition and builds missing summaries. Searches spanning multiple
segments still merge all bucket keys before choosing winners. Distinct IDs
are deduplicated across segments with the requested precision threshold.
Only nested hit projections are eligible. Root hit fetches, scored queries
and deferred terms use the ordinary query path.

A matching definition and the same live document bitmap are both required.
The background rewarmer for hot namespaces uses the last learned definition
on new segments, compaction outputs and segments with changed deletions.
It uses the available warm disk budget and at most 256 MiB of background
hydration per namespace per pass. A query repairs missed work on demand.
Unchanged readers survive manifest version changes. A process restart,
reader eviction or different overview can require a fresh build. No summary
files are written to storage.

Summary charges are capped at 8 MiB per reader and the smaller of 512 MiB
or one eighth of the searcher's live memory limit in total. Each reader's
high-water charge remains until eviction. The warmer remembers up to 128
namespace definitions. To verify reuse, bypass the response cache and
repeat the same overview on one replica. Expect hits for every eligible
nonempty segment and no builds on an unchanged second request.

## Local try-out

    KOSHA_DASHBOARD=on KOSHA_DATA_DIR=$(mktemp -d) KOSHA_API_KEY=sk-dev cargo run -p kosha-server
    KOSHA_HOST=http://localhost:8080 KOSHA_API_KEY=sk-dev python3 scripts/quickstart.py
    open http://localhost:8080/dashboard    # paste sk-dev
