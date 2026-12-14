# Kosha Look-Ahead Demo (#945)

A zero-dependency interactive search-as-you-type web app backed by `kosha-server`.
It seeds a restaurant & menu catalog and exercises every type-ahead feature live
as you type:

- **`match_bool_prefix`**: BM25-scored leading tokens + prefix-expanded last token,
  with optional fuzziness (`AUTO`, `1`, `2`), `AND`/`OR` operator toggle, and
  configurable `max_expansions` (showing the `prefix_expansions_truncated` badge
  when capped).
- **`edge_ngram` (`edge_ngram:1:15` + `asciifolding`)**: index-time prefix n-grams
  with query-side stripping (e.g. typing `caf` matches `Café Crème Brûlée`).
- **`match_phrase` (`last_as_prefix: true`)**: phrase-order prefix matching.
- **`POST /v1/namespaces/{ns}/complete`**: weighted autocomplete dropdown over
  columnar filter columns, ranked by numeric `popularity` (`max`) or live
  `doc_count`, filtered by cuisine.
- **OpenSearch DSL (`/opensearch/{idx}/_search`)**: drop-in `match_bool_prefix`.
- **Strong-consistency tail writes**: add a new dish from the sidebar *without
  flushing* and see it appear immediately in both search and `/complete`.

## Quick start

```bash
cargo build --release --locked -p kosha-server
python3 examples/typeahead-demo/app.py --spawn target/release/kosha-server
```

Then open <http://127.0.0.1:8787>.

## Automated smoke check

```bash
python3 examples/typeahead-demo/app.py --spawn target/release/kosha-server --self-test
```

## Pointing at an existing server

```bash
python3 examples/typeahead-demo/app.py --host http://127.0.0.1:8080 --api-key sk-kosha-dev
```
