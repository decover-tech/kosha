# Kosha Cloud Quickstart (Claude Code & Codex)

Go from nothing to your first search on **Kosha Cloud** (`https://mcp.getkosha.dev/mcp`) in a few minutes.

Kosha Cloud gives Claude Code, Codex, and your applications a managed BM25 + vector search index over your documents — no servers to run, no local index to maintain.

## 1. Connect your agent

### Claude Code

```bash
claude mcp add --transport http kosha https://mcp.getkosha.dev/mcp
```

Start Claude Code and ask it to list your indexes (for example, *"check my Kosha account"*). Claude Code opens your browser to sign in at `https://app.getkosha.dev` and authorize the connection via OAuth 2.1.

### Codex (CLI)

```bash
codex mcp add kosha --url https://mcp.getkosha.dev/mcp
codex mcp login kosha
```

`codex mcp login kosha` opens your browser to sign in and store the OAuth grant.

### Bearer-token fallback (CI, headless, or Codex Desktop)

For CI pipelines, headless machines, or environments where interactive OAuth is unavailable (including the Codex Desktop OAuth issue), pass a static API key via `--bearer-token-env-var`:

1. Create an API key from your dashboard at `https://app.getkosha.dev` (or ask an already-connected agent to call `create_api_key`).
2. Export it in your shell or CI secrets:

   ```bash
   export KOSHA_API_KEY=sk-kosha-...
   ```

3. Register the MCP server with the bearer-token flag:

   ```bash
   # Codex CLI / Codex Desktop
   codex mcp add kosha --url https://mcp.getkosha.dev/mcp --bearer-token-env-var KOSHA_API_KEY

   # Claude Code
   claude mcp add --transport http kosha https://mcp.getkosha.dev/mcp \
     --header "Authorization: Bearer ${KOSHA_API_KEY}"
   ```

You can also use the same `KOSHA_API_KEY` with the Python, TypeScript, or Go SDKs against `KOSHA_HOST=https://api.getkosha.dev`.

## 2. Add a payment method

New accounts start on the `unpaid` plan with no free-tier write allowance. The first time your agent tries to create an index or write documents, Kosha returns a `payment_required` response with a Stripe Checkout link — open the link once to add a card and move your account to the `launch` plan.

You can also ask your agent directly at any time:

> *"Give me a Kosha billing link so I can add a card."*

Your agent calls `billing_link` and hands you a Checkout URL (or a billing portal link once a card is on file).

## 3. Index your files and run your first search

Check the key first: `kosha whoami` (or `Kosha().whoami()` in Python) prints the tenant, the
masked key, its scopes and the plan.

### Local PDFs, DOCX, HTML, Markdown, or text files

From Claude Code or Codex, point the agent at a local folder:

> *"Index the PDFs in `./contracts` into a `contracts` index, then search for indemnity clauses."*

Behind the scenes, the agent:

1. Calls `upload_files` to get short-lived (15-minute), size-capped signed S3 PUT URLs and ready-to-run `curl` commands.
2. Runs the `curl` uploads locally (your file contents never pass through the LLM context window).
3. Polls `ingest_status` while Kosha's sandboxed ingest worker extracts text, splits pages, and indexes them into your `contracts` index, deleting the uploaded objects afterward.
4. Runs `search`, `grep`, `glob`, and `read` (by page or line range) to answer your question.

### Structured documents directly

For small JSON documents or notes, the agent can also call `index_documents` directly, then `search`, `semantic_search`, `filter`, `count`, or `aggregate`.

## Pricing summary

Kosha Cloud uses usage-based pricing with a monthly minimum per plan (no per-seat fee, no idle cluster charges):

| Plan | Monthly minimum | Storage | Writes | Queries |
| --- | ---: | ---: | ---: | ---: |
| **Launch** | $8 / mo | $0.165 / GB-month | $1.00 / billable GB | $0.50 / billable PB |
| **Scale** | $128 / mo | $0.165 / GB-month | $1.00 / billable GB | $0.50 / billable PB |
| **Enterprise** | $2,048 / mo | $222.75 / TB-month | $1.35 / billable GB | $67.50 / 100 PB |

- Queries have a 1.28 GB per-query floor with automatic volume tier discounts above 32 GB and 128 GB.
- Writes have a 10 KB per-request floor with automatic batch discounts.
- Check current-period usage any time by asking your agent (*"show my Kosha usage"*, which calls `usage`) or manage invoices and cards via `billing_link(kind="portal")`.

## Next steps

- Full MCP tool list and error codes: [clients/python/README.md](../clients/python/README.md#agent-tools-and-the-mcp-server)
- SDK quickstart (Python, TypeScript, Go), including hosted semantic and hybrid search with
  `all-minilm-l6-v2@1` and `multilingual-e5-small@1`: [docs/quickstart.md](quickstart.md)
- Agent memory and RAG examples: [docs/quickstart.md](quickstart.md#agent-memory-and-rag)
- Self-hosting Kosha: [deploy/selfhost/README.md](../deploy/selfhost/README.md)
