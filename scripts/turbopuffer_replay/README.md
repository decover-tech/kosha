# turbopuffer replay acceptance gate (#732)

Replays a turbopuffer-shaped application's traffic against Kosha through the
reference adapter and compares every response with the recorded one. It is
the gate for moving an application that runs on turbopuffer through its own
port to Kosha by replacing only the client under that port.

| File | What |
|------|------|
| `adapter.py` | Reference adapter: turbopuffer request → Kosha `/v1` request, Kosha response → turbopuffer shape. Its docstring has the full mapping table. |
| `replay.py` | Replays a recording, compares, reports mismatches by primitive; exit 1 on failure. |
| `make_fixtures.py` | Builds the synthetic recording in `fixtures/` from a seeded corpus and an independent brute-force reference (BM25, cosine kNN, filters, counts, groups). `--check` fails on drift. |
| `fixtures/` | Synthetic recording and schema, safe to commit. |

## Comparison rules

| Primitive | Pass when |
|-----------|-----------|
| `bm25`, `composite_rank`, `token_filter`, `filter_order` | same ids in the same order; rows whose recorded scores tie within `--score-tolerance` (1% relative: engines count overwritten and deleted rows in BM25 statistics differently) may swap, and a tie at the cut-off may be filled by other ids that tie in Kosha too |
| `count`, `group_count` | exactly equal |
| `knn` | tie-tolerant recall@10, averaged over the kNN queries, at least `--knn-recall` (0.95) |
| `write`, `msearch` | every request returns 200; conditional writes report the recorded `applied` / `skipped` statuses |
| `unsupported` | never: a construct the adapter cannot map fails the gate |

## Running

    cargo build -p kosha-server
    KOSHA_AUTH=disabled KOSHA_DATA_DIR=$(mktemp -d) target/debug/kosha-server &
    python3 scripts/turbopuffer_replay/replay.py --kosha http://localhost:8080

## Real recordings

Real recordings carry customer data. Keep them outside this repository (for
example in the private bucket the capture job writes to) and pass them in:

    python3 scripts/turbopuffer_replay/replay.py --kosha "$KOSHA_HOST" --api-key "$KOSHA_API_KEY" \
        --recording /private/app.jsonl --schema /private/schema.json \
        --namespace-prefix replay- --report /private/report.json

A recording is JSON lines: `{"kind": "write" | "query" | "multi_query",
"namespace", "request", "response"}`, with turbopuffer's request and
response bodies as the application sent and received them. The schema maps
each attribute to its Kosha field type (`Text`, `Keyword`, `Integer`,
`Float`, `Date`, `Boolean`, `Vector`).
