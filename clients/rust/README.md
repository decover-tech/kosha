# kosha-client (Rust SDK)

Official async Rust SDK for [Kosha](https://github.com/decover-tech/kosha) (BM25, kNN, and hybrid search). Implements the shared Kosha SDK contract ([`clients/SDK.md`](../SDK.md)) and retry policy ([`clients/conformance/RETRY.md`](../conformance/RETRY.md)).

## Install

```toml
[dependencies]
kosha-client = "0.1"
serde_json = "1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

## Quickstart

```bash
export KOSHA_HOST=http://localhost:8080
export KOSHA_API_KEY=sk-kosha-dev
```

```rust
use kosha_client::{doc_from_value, Kosha, NamespaceOptions, SearchOptions, F};
use serde_json::json;

#[tokio::main]
async fn main() -> kosha_client::Result<()> {
    let client = Kosha::from_env()?;
    let docs = client.namespace_with_options(
        "demo",
        NamespaceOptions::new().with_type("status", "keyword"),
    );

    docs.create(None, true, None).await?;
    docs.upsert(
        &[
            doc_from_value(json!({
                "id": "1",
                "title": "breach of contract",
                "status": "open",
                "year": 2024
            }))?,
            doc_from_value(json!({
                "id": "2",
                "title": "merger antitrust review",
                "status": "closed",
                "year": 2023
            }))?,
        ],
        None,
    )
    .await?;

    let res = docs
        .search(
            "breach",
            SearchOptions {
                filter: Some(F::eq("status", "open")),
                limit: Some(5),
                ..Default::default()
            },
            None,
        )
        .await?;

    for hit in &res.hits {
        println!("{} {:?} {}", hit.id, hit.score, hit.document["title"]);
    }
    Ok(())
}
```

## Features

- **Ordinary documents:** Plain JSON objects (or `serde::Serialize` structs via `doc_from_serialize`) with automatic type inference and declared overrides (`NamespaceOptions::with_type`).
- **Native escape hatch:** `ns.native()` exposes raw `/v1` wire field arrays and OpenAPI-generated types (`src/generated.rs`).
- **Lexical, semantic, and hybrid search:** `search`, `semantic_search`, `hybrid_search`, `count`, `aggregate`, `natural_language_schema()`.
- **Bulk, cursor pagination, and fan-out:** `bulk_upsert` (count/byte batching + duplicate-id ordering), `iterate` (`search_after` cursor), and `search_many` (bounded client-side concurrency).
- **Resilient transport:** Normative retry policy (`RETRY.md`) honoring server `retryable`, `retry_after_ms`, `Retry-After`, idempotency rules, and total retry budget.

## Development

```bash
# Regenerate wire types from api/openapi/v1/kosha.openapi.json
python3 tools/gen_types.py ../../api/openapi/v1/kosha.openapi.json src/generated.rs

# Unit + shared SDK fixture tests
cargo test

# Live conformance suite (requires KOSHA_CONFORMANCE_URL)
cargo test --test conformance -- --nocapture
```

## Releasing

Tag `clients/rust/vX.Y.Z` after bumping `version` in `Cargo.toml` and updating `CHANGELOG.md`. `.github/workflows/release-clients.yml` verifies the version, runs formatting/clippy/tests, and publishes to crates.io.
