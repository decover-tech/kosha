# kosha-client (Ruby SDK)

Official zero-dependency Ruby SDK for [Kosha](https://github.com/decover-tech/kosha) (BM25, kNN, and hybrid search). Implements the shared Kosha SDK contract ([`clients/SDK.md`](../SDK.md)) and normative retry policy ([`clients/conformance/RETRY.md`](../conformance/RETRY.md)) using only the Ruby standard library (`net/http`, `json`, `uri`, `time`, `date`, `cgi/escape`).

## Install

Requires Ruby `>= 3.1`. Add to your `Gemfile`:

```ruby
gem "kosha-client", "~> 0.1"
```

Or install directly:

```bash
gem install kosha-client
```

## Quickstart

```bash
export KOSHA_HOST=http://localhost:8080
export KOSHA_API_KEY=sk-kosha-dev
```

```ruby
require "kosha"

kosha = Kosha.new # reads KOSHA_HOST and KOSHA_API_KEY
docs = kosha.namespace("demo", types: { status: "keyword" })

docs.create
docs.upsert([
  { id: "1", title: "breach of contract", status: "open", year: 2024 },
  { id: "2", title: "merger antitrust review", status: "closed", year: 2023 }
])

result = docs.search("breach", filter: Kosha::F.eq("status", "open"), limit: 5)
result["hits"].each do |hit|
  puts "#{hit['id']} #{hit['score'].round(3)} #{hit['document']['title']}"
end

puts docs.get("2")["year"] # => 2023
puts docs.count["count"]   # => 2
```

## Features

- **Zero runtime dependencies:** Uses Ruby stdlib only (`net/http`, `json`, `uri`, `time`, `date`, `cgi/escape`).
- **Ordinary documents:** Plain Ruby Hashes (string or symbol keys) with deterministic type inference, declared overrides (`types:`), `Time`/`Date`/`DateTime` ISO 8601 encoding, and normalized search results preserving all server diagnostics.
- **Native escape hatch:** `ns.native` (`Kosha::NativeNamespace`) exposes raw `/v1` wire field arrays alongside OpenAPI-generated wire models (`Kosha::Generated`).
- **Lexical, semantic, and hybrid search:** `search`, `semantic_search`, `hybrid_search`, `count`, `aggregate`, `Kosha::NATURAL_LANGUAGE_SCHEMA`, and `Kosha::F` filter/aggregation builders.
- **Bulk, cursor pagination, and fan-out:** `bulk_upsert` (UTF-8 byte/count batching, duplicate-ID coalescing, and in-flight ordering barriers), lazy `Enumerator` `iterate` (`search_after` cursor), and bounded-concurrency `search_many`.
- **Resilient transport:** Normative retry policy (`RETRY.md`) honoring `details.outcome == "unknown"`, body `retryable`, `retry_after_ms`, `Retry-After` (delta-seconds and HTTP-date), per-route idempotency, `max_retry_after_ms`, and `total_budget_ms` with byte-for-byte UTF-8 JSON replay.

## Development

```bash
# Regenerate OpenAPI wire models from api/openapi/v1/kosha.openapi.json
python3 tools/gen_types.py ../../api/openapi/v1/kosha.openapi.json lib/kosha/generated.rb

# Run unit + shared SDK fixture tests (stdlib Minitest, zero external gems required)
rake test

# Run live conformance suite (requires KOSHA_CONFORMANCE_URL)
ruby -Ilib:test test/conformance_test.rb
```

## Releasing

Tag `clients/ruby/vX.Y.Z` after bumping `Kosha::VERSION` in `lib/kosha/version.rb` and updating `CHANGELOG.md`.
