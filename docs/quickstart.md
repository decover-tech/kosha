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

<!-- tested -->
```python
from kosha_client import Kosha

kosha = Kosha()
print(kosha.whoami())          # tenant, masked key, scopes: the setup check (CLI: kosha whoami)
docs = kosha.namespace("quickstart-demo")
docs.upsert([{"id": "1", "title": "breach of contract"}])
print(docs.search("breach")["hits"])
print(docs.search("who breached the contract?", operator="or")["hits"])  # natural-language question
```

Hits are `{id, score, document, highlight}`; see [SDK.md](../clients/SDK.md#search-hits).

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

`kosha.list_embedding_models()` lists the models a schema may name. Kosha Cloud serves two local
CPU models (both 384 dims, cosine):

- `all-minilm-l6-v2@1` — English
- `multilingual-e5-small@1` — 100+ languages (including Sinhala, Tamil, Arabic, French, Spanish, and
  Japanese); Kosha adds E5's `"passage: "` and `"query: "` prefixes server-side so clients pass
  plain text

Write the text to embed into the vector field itself:

```python
notes = kosha.namespace("notes")
notes.create(schema={"fields": {"emb": {"embedding": {"model": "all-minilm-l6-v2@1", "dims": 384, "provider": "onnx"}}}})
notes.upsert([{"id": "1", "text": "A kitten naps on a rug", "emb": "A kitten naps on a rug"}])
notes.semantic_search("emb", text="sleepy feline", k=5)
notes.hybrid_search("kitten", "emb", semantic_text="small cat resting")
```

For multilingual and cross-lingual retrieval (no manual `"query: "` / `"passage: "` prefixes needed):

```python
menu = kosha.namespace("menu")
menu.create(schema={"fields": {"emb": {"embedding": {"model": "multilingual-e5-small@1", "dims": 384, "provider": "onnx"}}}})
menu.upsert([
    {"id": "si", "text": "කුකුල් මස් කොත්තු රොටි", "emb": "කුකුල් මස් කොත්තු රොටි"},
    {"id": "ta", "text": "சூடான மசாலா தேநீர்", "emb": "சூடான மசாலா தேநீர்"},
    {"id": "en", "text": "Fresh salmon sashimi and sushi", "emb": "Fresh salmon sashimi and sushi"},
])
menu.semantic_search("emb", text="hot spiced tea", k=2)   # finds "ta" across languages
```

See [Local ONNX models](configuration.md#local-onnx-models) for benchmark recall/latency numbers and
how to bring your own ONNX model.

### Agent memory and RAG

- [clients/examples/agent-memory](../clients/examples/agent-memory): remember / recall / forget
  tools for a Claude tool loop, with an offline mode and an end-to-end test.
- RAG in 30 lines, [clients/examples/rag](../clients/examples/rag): `kosha_client.rag.index_chunks`
  packs paragraphs into overlapping, page-aware chunks with stable ids, so re-ingesting a file
  replaces its old chunks:

```python
from kosha_client import NATURAL_LANGUAGE_SCHEMA, Kosha
from kosha_client.rag import index_chunks

docs = Kosha().namespace("rag")
docs.create(schema=NATURAL_LANGUAGE_SCHEMA)
index_chunks(docs, "handbook.pdf", path="handbook.pdf")
for hit in docs.search("how many vacation days?", limit=5)["hits"]:
    print(hit["document"]["page"], hit["document"]["text"])
```

`scripts/quickstart.py` remains as a scripted alternative to the CLI flow.
