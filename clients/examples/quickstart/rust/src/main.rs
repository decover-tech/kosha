//! Kosha quickstart: write ordinary documents, then search them.
//!
//!   export KOSHA_HOST=... KOSHA_API_KEY=...
//!   cargo run

use std::time::{SystemTime, UNIX_EPOCH};

use kosha_client::{doc_from_value, Kosha, NamespaceOptions, SearchOptions, F};
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Kosha::from_env()?; // reads KOSHA_HOST and KOSHA_API_KEY
    let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let ns_name = format!("quickstart-{:x}", suffix & 0xffff_ffff);
    let docs = client.namespace_with_options(
        &ns_name,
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
    if res.hits.len() != 1 || res.hits[0].id != "1" {
        return Err(format!("unexpected hits: {:?}", res.hits).into());
    }

    let doc = docs.get("2", None).await?.ok_or("doc 2 not found")?;
    if doc.get("year") != Some(&json!(2023)) {
        return Err(format!("unexpected doc 2: {doc:?}").into());
    }

    let count = docs.count(None, true, None).await?;
    println!("count: {}", count.count);

    client.delete_namespace(docs.name(), None).await?;
    Ok(())
}
