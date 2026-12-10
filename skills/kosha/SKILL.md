---
name: kosha
description: >-
  Add full-text (BM25), vector (kNN), or hybrid (RRF) search to an app; index
  and search local PDFs, DOCX, HTML, Markdown, or text files; replace or
  migrate from Elasticsearch/OpenSearch; search or ranged-read large document
  corpora; deploy Kosha locally with Docker/self-host or connect to Kosha Cloud
  via MCP.
---

# Kosha

Kosha is an Apache-2.0, storage-disaggregated search engine in Rust (S3 is the
source of truth, local NVMe is a read-through cache). It supports BM25 lexical
search, vector kNN, hybrid RRF, filters, aggregations, highlighting, and
ranged document reads.

The same application code works against **Kosha Cloud** and **self-hosted
Kosha** — only `KOSHA_HOST` and `KOSHA_API_KEY` change.

## Choose a path

- **Hosted (Kosha Cloud)** — fastest for indexing documents from an agent,
  building apps without running infrastructure, or giving coding agents
  persistent search over PDFs/DOCX/large corpora.
- **Self-hosted** — local Docker container for quick dev, or the durable
  single-machine stack (`deploy/selfhost/bootstrap.sh`) with Postgres + S3-compatible
  storage.

---

## Path A: Hosted (Kosha Cloud via MCP)

### 1. Connect the hosted MCP server

Endpoint: `https://mcp.getkosha.dev/mcp` (Streamable HTTP, OAuth 2.1).

- **Claude Code:**
  ```bash
  claude mcp add --transport http kosha https://mcp.getkosha.dev/mcp
  ```
- **Codex CLI:**
  ```bash
  codex mcp add kosha --url https://mcp.getkosha.dev/mcp
  codex mcp login kosha
  ```
- **CI / headless / bearer-token fallback:**
  ```bash
  export KOSHA_API_KEY=sk-kosha-...
  # Claude Code
  claude mcp add --transport http kosha https://mcp.getkosha.dev/mcp \
    --header "Authorization: Bearer ${KOSHA_API_KEY}"
  # Codex
  codex mcp add kosha --url https://mcp.getkosha.dev/mcp --bearer-token-env-var KOSHA_API_KEY
  ```

### 2. Inspect account & create an index

1. Call `account` and `list_indexes` to check standing and existing indexes.
2. Call `create_index(index="<name>")` (schema is optional; field types are
   inferred on first write).
3. **Billing gate:** New accounts start on `unpaid` with no free-tier writes.
   If a write returns `payment_required` or `quota_exceeded`, pass the returned
   `checkout_url` (or call `billing_link`) to the user so they can add a card.
   Never open billing links yourself.

### 3. Ingest documents

- **Local PDF, DOCX, HTML, Markdown, or text files** (preferred for files —
  bytes upload directly to S3 and never enter the LLM context window):
  1. Call `upload_files(index="<name>", files=[{"path": "/dir/file.pdf", "local_path": "./dir/file.pdf", "size_bytes": 12345}])`.
  2. Run the returned `curl` PUT commands locally (signed URLs expire in 15 minutes).
  3. Poll `ingest_status(job_id="<id>")` until finished.
- **Structured JSON documents / small records:**
  Call `index_documents(index="<name>", documents=[{"id": "1", "fields": {"title": "...", "path": "/a/b.txt", "year": 2024}}], keyword_fields=["status"])`.

### 4. Search and read via MCP

Prefer Kosha MCP tools over local `grep`/`glob` for ranked relevance, semantic
or hybrid queries, PDFs/DOCX, and large corpora:

- `search(query, index, filter, fields, max_results)` — BM25 keyword search.
- `semantic_search(field, query, index, filter, k, hybrid=True)` — vector kNN
  or hybrid BM25+kNN fused with RRF.
- `count(filter, query, index)` / `aggregate(aggs, filter, query, index)` —
  size and summarize result sets before paging.
- `filter(filter, index, sort, search_after)` / `glob(pattern, index)` —
  exact metadata filters and gitignore-style path matching (`**/*.pdf`).
- `grep(pattern, index, path_glob, filter, query, regex, case_insensitive, context)` —
  matching lines with context, `grep -n -C` style, over indexed text (PDFs and
  DOCX included); pass `query` to grep only the top BM25 hits of a big index,
  and `next_search_after` to scan the next `max_docs` documents.
- `read(id=..., path=..., index=..., start_line=..., end_line=..., page=..., byte_start=..., byte_end=...)` —
  fetch full text or a targeted line/page/byte range when hits are truncated
  (`truncated_fields`).

### 5. Mint an API key for the user's application

Call `create_api_key(description="<app>", scopes=["read", "write"], indexes=["<name>"])`.
The secret (`api_key`) is returned once — hand it to the user and do not repeat
it later. Configure the app with:

```bash
export KOSHA_HOST=https://api.getkosha.dev
export KOSHA_API_KEY=sk-kosha-...
```

---

## Path B: Self-hosted Kosha

### 1. Start the server

- **Quick ephemeral local dev (in-memory catalog, container disk):**
  ```bash
  docker run --rm -p 8080:8080 \
    -e KOSHA_API_KEY=sk-kosha-dev \
    -e KOSHA_ROLE=standalone \
    decoverai/kosha:latest
  ```
  Verify with `curl -s http://localhost:8080/healthz`.

- **Durable single-machine stack (Postgres + S3-compatible store + generated keys):**
  ```bash
  git clone --depth 1 https://github.com/decover-tech/kosha && cd kosha/deploy/selfhost
  ./bootstrap.sh
  set -a; . ./kosha.env; set +a   # exports KOSHA_HOST and KOSHA_API_KEY
  ```

### 2. Ingest local files with `kosha-ingest`

```bash
pip install 'kosha-client[ingest]'
kosha-ingest ./docs --namespace my-index --prefix /docs/
```

- Supports `.pdf`, `.docx`, `.html`, `.htm`, `.md`, `.txt`.
- Idempotent via `content_sha256` (re-running skips unchanged files; pass
  `--force` to re-index, `--per-page` for one document per page).
- Optional local stdio MCP server: `pip install 'kosha-client[mcp]'` then run
  `kosha-mcp --allow-writes` with `KOSHA_HOST` and `KOSHA_API_KEY` set.

---

## Wire the SDK into the user's codebase

Strong read-your-writes consistency is the default — **no `flush()` is needed**
before searching.

### Python (`pip install kosha-client`)

```python
from kosha_client import F, Kosha  # or AsyncKosha

kosha = Kosha()  # reads KOSHA_HOST and KOSHA_API_KEY
docs = kosha.namespace("docs", types={"status": "keyword"})
docs.create()  # idempotent (exist_ok=True)

docs.upsert([
    {"id": "1", "title": "breach of contract", "status": "open", "year": 2024},
    {"id": "2", "title": "merger antitrust review", "status": "closed", "year": 2023},
])

res = docs.search("breach", filter=F.all_of(F.eq("status", "open"), F.range_("year", gte=2020)))
for hit in res["hits"]:
    print(hit["id"], hit["score"], hit["document"]["title"])
```

Also available on the namespace handle: `update`, `bulk_upsert`, `get`,
`delete`, `count`, `aggregate`, `semantic_search`, `hybrid_search`, `iterate`,
`search_many`, `create_branch`.

### TypeScript (`npm install @decover/kosha`)

```ts
import { F, Kosha } from "@decover/kosha";

const kosha = new Kosha(); // reads KOSHA_HOST and KOSHA_API_KEY
const docs = kosha.namespace("docs", { types: { status: "keyword" } });
await docs.create();

await docs.upsert([
  { id: "1", title: "breach of contract", status: "open", year: 2024 },
]);

const { hits } = await docs.search("breach", {
  filter: F.eq("status", "open"),
  limit: 10,
});
```

### Go (`go get github.com/decover-tech/kosha/clients/go`)

```go
client, err := kosha.NewClient() // reads KOSHA_HOST and KOSHA_API_KEY
docs := client.Namespace("docs", kosha.WithTypes(map[string]string{"status": "keyword"}))
_, err = docs.Create(ctx, nil, true)
_, err = docs.Upsert(ctx, []kosha.Doc{
    {"id": "1", "title": "breach of contract", "status": "open", "year": 2024},
})
res, err := docs.Search(ctx, "breach", kosha.SearchOptions{
    Filter: kosha.Eq("status", "open"),
    Limit:  10,
})
```

### Migrating from Elasticsearch / OpenSearch

- For new code, use the native `Kosha` / `Namespace` API above.
- For incremental Python migrations, `KoshaClient` provides an OpenSearch-compatible
  adapter (`KOSHA_COMPAT_STRICT=1` turns compatibility warnings into errors).
- Remove explicit `flush()` calls before search; strong reads see acknowledged
  writes immediately.
- Reference docs: `https://getkosha.dev/docs/` and `https://getkosha.dev/llms.txt`.
