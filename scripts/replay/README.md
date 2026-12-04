# OpenSearch replay (#723)

Replays an application's request corpus against OpenSearch and Kosha over
the same documents, through stock `opensearch-py` (Kosha on its
`/opensearch` routes), and reports each request as `pass`, `divergent` or
`rejected` (Kosha refused it with a 400).

```bash
docker run -d -p 127.0.0.1:9200:9200 -e discovery.type=single-node \
  -e DISABLE_SECURITY_PLUGIN=true -e DISABLE_INSTALL_DEMO_CONFIG=true \
  public.ecr.aws/opensearchproject/opensearch:2.18.0
cargo build -p kosha-server
pip install opensearch-py
python3 scripts/replay/replay.py --spawn target/debug/kosha-server \
  --markdown replay-report.md
```

`--mappings FILE` sets the index mappings (default: the synthetic ones, or
dynamic mappings with both `--docs` and `--corpus`). `--host URL --api-key KEY` replays against a running server instead. Both
engines get a `replay` index; an existing one is deleted only with `--reset`.

**What is compared:** search totals and hit ids (as a set when the page
holds every match; in order under an explicit sort, with `_source`; a
truncated score-ranked page passes at 90% overlap, since Lucene's lossy
length norms reorder near-ties), aggregation buckets and values, the ids of
every scroll page, write responses, and every document's `_source` after
each write.

**Corpus:** without `--corpus`, `corpus.py` generates a synthetic
case-management index and the requests a search application sends against
it. A captured corpus uses the same JSON-lines shape (see `corpus.py`); pass
the documents with `--docs`. Strip identifiers and text before committing
one, or run it from a private workflow.

**Gate:** a request that is not `pass` fails the run unless it is listed in

- `accepted.json`: divergences the application owner accepted, with why;
- `known.json`: gaps still to fix. The run notes when one starts passing.

CI (`conformance.yml`) runs the synthetic corpus on every PR and writes the
report to the job summary.
