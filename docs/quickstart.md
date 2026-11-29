# CLI and SDK quickstart

The shortest path, with Docker and curl, is the [README](../README.md#60-second-quickstart).
This page is the CLI and SDK walkthrough. For a durable self-hosted server, see [deploy/selfhost](../deploy/selfhost/README.md).

## Quickstart (test as a customer would)

```bash
# 1. Start Kosha locally
docker compose up --build

# 2. Install the CLI (or use cargo run -p kosha-cli -- …)
cargo install --path crates/kosha-cli

# 3. In another terminal, explore the index
export KOSHA_HOST=http://localhost:8080
export KOSHA_API_KEY=sk-kosha-dev

kosha health
kosha index -n quickstart-demo --file crates/kosha-cli/examples/docs.jsonl
kosha flush -n quickstart-demo
kosha search -n quickstart-demo "breach"
kosha stats -n quickstart-demo

# Vector search (the example docs carry a 4-dimensional `embedding`)
kosha index -n quickstart-demo --file crates/kosha-cli/examples/vectors.jsonl
kosha flush -n quickstart-demo
kosha search -n quickstart-demo --knn-field embedding --knn-vector '[0.85,0.15,0,0.05]'
```

See [crates/kosha-cli/README.md](../crates/kosha-cli/README.md) for profiles
(`~/.kosha/config.toml`), `--json` output, hybrid search / sort / cursor
flags, admin commands, shell completions, and the `kosha curl` escape hatch.

## From an application

The SDKs read the same `KOSHA_HOST` and `KOSHA_API_KEY`. Basic lexical search needs no
embedding model:

```bash
pip install kosha-client
```

```python
from kosha_client import Kosha

docs = Kosha().namespace("quickstart-demo")
docs.upsert([{"id": "1", "title": "breach of contract"}])
print(docs.search("breach")["hits"])
```

Runnable Python, TypeScript and Go versions: [clients/examples/quickstart](../clients/examples/quickstart)
(`run.sh published` installs the released packages in clean projects). The contract is
[clients/SDK.md](../clients/SDK.md).

### Optional: semantic search

Query by text needs an embedding model configured on the namespace's vector field (see
`put_schema` and [configuration](configuration.md)); query by vector does not:

```python
docs.upsert([{"id": "1", "title": "breach of contract", "emb": [0.1] * 8}])
docs.semantic_search("emb", vector=[0.1] * 8, k=5)
```

`scripts/quickstart.py` remains as a scripted alternative to the CLI flow.
