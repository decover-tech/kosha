"""``kosha-mcp``: Kosha as a Model Context Protocol server (#584).

Exposes ``AgentTools`` as MCP tools over stdio (the default, for Claude
Desktop, Claude Code, Cursor) or streamable HTTP. Needs the ``mcp`` extra:
``pip install 'kosha-client[mcp]'``. Configure with ``KOSHA_HOST``,
``KOSHA_API_KEY`` and optionally ``KOSHA_NAMESPACE`` (the default `index`);
a ``read``-scoped key is enough unless ``--allow-writes`` is given.

``--transport http --auth oauth`` is the hosted, multi-tenant mode (#624):
an OAuth protected resource where each caller's access token is swapped for
its own tenant key. See ``kosha_client/mcp_hosted.py``.

Tools run on the event loop over ``AsyncAgentTools`` (``AsyncKoshaClient``):
no tool call holds a worker thread while it waits on Kosha. Only the S3/SQS
calls of ``upload_files`` and ``ingest_status`` (boto3, blocking) run in a
worker thread.
"""

from __future__ import annotations

import argparse
import contextvars
import functools
import ipaddress
import os
from typing import Any, Callable

from .agent import DEFAULT_MAX_RESULTS, AsyncAgentTools
from .ingest_jobs import (
    DEFAULT_MAX_FILE_BYTES,
    DEFAULT_UPLOAD_PREFIX,
    IngestJobManager,
    JobNotFoundError,
    S3UploadStore,
)
from .native import KoshaConfigError
from .transport import KoshaRequestError

INSTRUCTIONS = """\
Kosha is a search engine over the user's documents, kept in named indexes
(`list_indexes`; every search tool takes an `index`).

Prefer Kosha over local `grep`/`glob` when you need:
- Ranked relevance (`search` for BM25 keywords) or meaning-based / combined
  retrieval (`semantic_search`, with `hybrid=True` for BM25 + vector RRF).
- Binary or rich documents that grep cannot read (PDF, DOCX, HTML): ingest
  local files with `upload_files` (returns signed S3 PUT URLs and `curl` lines
  so file bytes stay out of context), run the uploads, then poll
  `ingest_status` until finished.
- Large corpora where scanning files is slow or noisy: narrow with `filter`
  (e.g. {"prefix": {"path": "/contracts/2024/"}}) or `glob` (e.g.
  "/contracts/**/*.pdf"), and size result sets with `count` / `aggregate`
  before paging.
- Targeted ranged reads: every hit has an `id` and, when indexed with one, a
  `path`; long field values are cut to a snippet (`truncated_fields` names
  them) — use `read` to fetch the full text or a specific line, page, or byte
  range instead of loading whole documents into context.

To find exact lines, use `grep`: it returns `grep -n -C`-style matches
with context from the indexed text, PDFs and DOCX included; pass `query`
to grep only the top BM25 hits of a large index.

A failed call starts with a stable code: `payment_required` and
`quota_exceeded` carry a billing link to give the user (never follow it
yourself); `not_found`, `invalid_query` and `invalid_argument` mean fix the
call."""

# Where GET / on the HTTP transport sends a browser.
DOCS_URL = "https://getkosha.dev/docs/mcp-and-agents/"

READ_ONLY = {"readOnlyHint": True, "openWorldHint": False}
WRITES = {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False}
DESTRUCTIVE = {"readOnlyHint": False, "destructiveHint": True, "openWorldHint": False}

# OAuth scopes (hosted mode): what a token must carry to call each tool.
SCOPE_READ = "kosha:read"
SCOPE_WRITE = "kosha:write"
SCOPE_BILLING = "kosha:billing"
SCOPES = [SCOPE_READ, SCOPE_WRITE, SCOPE_BILLING]

# Server error codes (docs/api/errors.md) folded into `quota_exceeded`.
_QUOTA_CODES = {
    "namespace_quota_exceeded",
    "doc_quota_exceeded",
    "storage_quota_exceeded",
    "vector_dims_exceeded",
}

_CURRENT: contextvars.ContextVar[AsyncAgentTools] = contextvars.ContextVar("kosha_agent_tools")


def _tools() -> AsyncAgentTools:
    return _CURRENT.get()


class ToolDenied(Exception):
    """A call refused before reaching Kosha: ``code`` is the stable code."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def error_code(error: Exception) -> str:
    """The stable tool error code for a failed call."""
    if isinstance(error, KoshaConfigError):
        return "invalid_argument"
    if isinstance(error, JobNotFoundError):
        return "not_found"
    if not isinstance(error, KoshaRequestError):
        return "internal"
    code = error.code or ""
    details = error.info.get("details") or {}
    reason = error.info.get("reason") or details.get("reason") or ""
    status = error.status_code
    if code == "payment_required" or status == 402:
        return "payment_required"
    if code in _QUOTA_CODES or reason in _QUOTA_CODES:
        return "quota_exceeded"
    if code == "payload_too_large" and details.get("scope") == "tenant":
        return "quota_exceeded"
    if code in ("not_found", "namespace_not_found") or status == 404:
        return "not_found"
    if code == "invalid_query":
        return "invalid_query"
    if code == "already_exists":
        return "already_exists"
    if status in (400, 413, 422):
        return "invalid_argument"
    if status == 401:
        return "unauthenticated"
    if status == 403:
        return "permission_denied"
    if status == 429:
        return "rate_limited"
    if status in (0, 502, 503, 504) or error.retryable:
        return "unavailable"
    return "internal"


def tool_error(
    error: Exception, checkout_url: str | None = None, billing_url: str | None = None
):
    """``error`` as an MCP tool result: ``isError``, text starting with the
    stable code, and the same facts as ``structuredContent["error"]``. A
    billing or quota refusal carries a Checkout link to pay or upgrade:
    ``checkout_url`` (a live session, see ``_checkout_url``) or else
    ``billing_url``."""
    from mcp.types import CallToolResult, TextContent

    code = getattr(error, "code", None) if isinstance(error, ToolDenied) else error_code(error)
    message = getattr(error, "message", None) or getattr(error, "error", None) or str(error)
    out: dict[str, Any] = {"code": code, "message": message}
    if isinstance(error, KoshaRequestError):
        details = error.info.get("details") or {}
        for key in ("reason", "plan", "state", "limit", "meter", "used", "included"):
            value = details.get(key, error.info.get(key))
            if value is not None:
                out[key] = value
        if error.retry_after_ms is not None and code in ("rate_limited", "unavailable"):
            out["retry_after_ms"] = error.retry_after_ms
        if error.request_id:
            out["request_id"] = error.request_id
    lines = [f"{code}: {message}"]
    if code in ("payment_required", "quota_exceeded"):
        url = checkout_url or billing_url
        if url:
            out["checkout_url"] = url
            what = "Add a payment method" if code == "payment_required" else "Upgrade the plan"
            lines.append(f"{what} at {url}")
        if "limit" in out:
            lines.append(f"Limit: {out['limit']}")
    elif code == "rate_limited" and "retry_after_ms" in out:
        lines.append(f"Retry after {out['retry_after_ms']} ms.")
    return CallToolResult(
        content=[TextContent(type="text", text="\n".join(lines))],
        structuredContent={"error": out},
        isError=True,
    )


async def _checkout_url(tools: AsyncAgentTools | None) -> str | None:
    # Checkout is open to every tenant whatever it owes (billing never
    # gates it), so it works for the very refusal being reported.
    if tools is None:
        return None
    try:
        return (await tools.billing_link("checkout")).get("url")
    except Exception:  # noqa: BLE001 - the original error is what matters
        return None


# Takes the scopes a tool needs; returns its AsyncAgentTools, whether the
# caller may be handed billing links (`kosha:billing`), and whether the call
# owns those tools (and closes them, with their client, when it is done).
Resolver = Callable[[tuple], "tuple[AsyncAgentTools, bool, bool]"]


def _fixed(tools: AsyncAgentTools) -> Resolver:
    return lambda _scopes: (tools, True, False)


def oauth_resolver(tools_for_key: Callable[[str], AsyncAgentTools]) -> Resolver:
    """Hosted mode: the caller's token must carry the tool's scope, and
    calls go out with the tenant key its grant was swapped for. Each call
    gets its own tools from ``tools_for_key`` and closes them afterwards."""
    from mcp.server.auth.middleware.auth_context import get_access_token

    def resolve(scopes: tuple) -> tuple[AsyncAgentTools, bool, bool]:
        token = get_access_token()
        api_key = getattr(token, "api_key", None)
        if token is None or not api_key:
            raise ToolDenied("unauthenticated", "no valid access token")
        missing = [s for s in scopes if s not in token.scopes]
        if missing:
            names = ", ".join(f"`{s}`" for s in missing)
            raise ToolDenied(
                "permission_denied",
                f"this connection was not granted {names}; reconnect and approve it",
            )
        return tools_for_key(api_key), SCOPE_BILLING in token.scopes, True

    return resolve


async def _caller_identity(
    tools: AsyncAgentTools, default_tenant: str | None = None
) -> tuple[str, str | None]:
    """Return ``(tenant, grant)`` for the active tool call."""
    try:
        from mcp.server.auth.middleware.auth_context import get_access_token

        token = get_access_token()
    except Exception:  # noqa: BLE001
        token = None
    grant = getattr(token, "grant", None) if token is not None else None
    tenant = getattr(token, "tenant", None) if token is not None else None
    if not tenant:
        try:
            acct = await tools.account()
            if isinstance(acct, dict) and isinstance(acct.get("tenant"), str) and acct["tenant"]:
                tenant = acct["tenant"]
        except Exception:  # noqa: BLE001
            tenant = None
    if not tenant:
        tenant = default_tenant or grant or "default"
    return str(tenant), grant


def build_server(
    tools: AsyncAgentTools | None,
    allow_writes: bool = False,
    *,
    resolver: Resolver | None = None,
    billing_url: str | None = None,
    ingest_manager: IngestJobManager | None = None,
    default_tenant: str | None = None,
    **settings: Any,
):
    """An ``mcp`` ``FastMCP`` server whose tools call ``tools`` (or, in
    hosted mode, the ``AsyncAgentTools`` ``resolver`` returns for each
    call)."""
    import anyio
    from mcp.server.fastmcp import FastMCP

    if resolver is None:
        if tools is None:
            raise ValueError("build_server needs `tools` or a `resolver`")
        if not isinstance(tools, AsyncAgentTools):
            # Blocking AgentTools would fail on the first await (and the
            # caller-identity lookup would quietly fall back to the default
            # tenant), so refuse them up front.
            raise TypeError("build_server needs AsyncAgentTools, not the blocking AgentTools")
        resolver = _fixed(tools)
    server = FastMCP("kosha", instructions=INSTRUCTIONS, **settings)

    async def run(fn: Callable, tools: AsyncAgentTools, may_bill: bool, kwargs: dict) -> Any:
        # This call's tools, for this task only (each call runs in its own).
        current = _CURRENT.set(tools)
        try:
            return await fn(**kwargs)
        except (KoshaRequestError, KoshaConfigError, JobNotFoundError) as e:
            # A live Checkout session only for callers granted billing.
            checkout = await _checkout_url(tools) if may_bill else None
            return tool_error(e, checkout, billing_url)
        finally:
            _CURRENT.reset(current)

    def tool(scope: str | tuple, annotations: dict, *, title: str) -> Callable:
        # `title` is the human-readable name clients show (MCP 2025-06-18
        # Tool.title). It is also set as `annotations.title` for clients that
        # only read the older field. The Claude connectors directory requires
        # one on every tool.
        scopes = scope if isinstance(scope, tuple) else (scope,)

        def register(fn: Callable) -> Callable:
            @functools.wraps(fn)
            async def call(**kwargs: Any) -> Any:
                try:
                    tools, may_bill, owned = resolver(scopes)
                except ToolDenied as e:
                    return tool_error(e)
                try:
                    return await run(fn, tools, may_bill, kwargs)
                finally:
                    if owned:
                        await tools.aclose()

            server.tool(title=title, annotations={**annotations, "title": title})(call)
            return call

        return register

    @tool(SCOPE_READ, READ_ONLY, title="Keyword search")
    async def search(
        query: str,
        index: str | None = None,
        filter: dict | None = None,
        fields: list[str] | None = None,
        max_results: int = DEFAULT_MAX_RESULTS,
        include_fields: list[str] | None = None,
    ) -> dict:
        """Keyword (BM25) search. `filter` is a Kosha filter clause such as
        {"term": {"status": "final"}} or {"bool": {"must": [...]}}; `fields`
        restricts matching to those text fields; `include_fields` limits the
        stored fields returned."""
        return await _tools().search(query, index, filter, fields, max_results, include_fields)

    @tool(SCOPE_READ, READ_ONLY, title="Semantic search")
    async def semantic_search(
        field: str,
        query: str | None = None,
        vector: list[float] | None = None,
        index: str | None = None,
        filter: dict | None = None,
        k: int = DEFAULT_MAX_RESULTS,
        hybrid: bool = False,
        include_fields: list[str] | None = None,
    ) -> dict:
        """Vector (kNN) search on the vector `field`, for `query` (embedded
        by the server) or a raw `vector`. `hybrid` also runs `query` as
        keyword search and fuses the two rankings (RRF)."""
        return await _tools().semantic_search(
            field, query, vector, index, filter, k, hybrid, include_fields
        )

    @tool(SCOPE_READ, READ_ONLY, title="Filter documents")
    async def filter(
        filter: dict,
        index: str | None = None,
        sort: list | None = None,
        max_results: int = DEFAULT_MAX_RESULTS,
        search_after: list | None = None,
        include_fields: list[str] | None = None,
    ) -> dict:
        """Documents matching a filter clause, unscored: term, terms, range,
        prefix, exists, bool, ... `sort` (e.g. [{"date": {"order": "desc"}}])
        pages: pass the previous page's `next_search_after` as
        `search_after`."""
        return await _tools().filter(filter, index, sort, max_results, search_after, include_fields)

    @tool(SCOPE_READ, READ_ONLY, title="Find documents by path pattern")
    async def glob(
        pattern: str,
        index: str | None = None,
        case_insensitive: bool = False,
        max_results: int = DEFAULT_MAX_RESULTS,
        search_after: list | None = None,
        include_fields: list[str] | None = None,
    ) -> dict:
        """Documents whose path matches a gitignore-style glob, in path
        order: `*`, `?` and [classes] stay within one directory, `**` spans
        any number, {pdf,docx} is alternation. Returns ids and paths; page
        with the previous page's `next_search_after` as `search_after`."""
        return await _tools().glob(
            pattern, index, case_insensitive, max_results, search_after, include_fields
        )

    @tool(SCOPE_READ, READ_ONLY, title="List paths")
    async def ls(
        prefix: str = "/",
        index: str | None = None,
        filter: dict | None = None,
        limit: int = DEFAULT_MAX_RESULTS,
    ) -> dict:
        """List immediate subdirectories (with document counts) and direct files
        under `prefix` (default "/"), sorted directories first. Composes with an
        optional `filter` clause."""
        return await _tools().ls(prefix, index, filter, limit)

    @tool(SCOPE_READ, READ_ONLY, title="Read document")
    async def read(
        id: str | None = None,
        path: str | None = None,
        index: str | None = None,
        field: str | None = None,
        start_line: int | None = None,
        end_line: int | None = None,
        page: int | None = None,
        byte_start: int | None = None,
        byte_end: int | None = None,
        max_bytes: int | None = None,
    ) -> dict:
        """Read one document by `id` or `path`: the whole text, lines
        `start_line`..`end_line` (1-based, inclusive), one `page`, or bytes
        `byte_start`..`byte_end`. `field` defaults to the text field. A cut
        over `max_bytes` (default 64 KiB) is marked `truncated`; continue
        with `byte_start` = the returned `byte_end`."""
        return await _tools().read(
            id, path, index, field, start_line, end_line, page, byte_start, byte_end, max_bytes
        )

    @tool(SCOPE_READ, READ_ONLY, title="Grep lines")
    async def grep(
        pattern: str,
        index: str | None = None,
        path_glob: str | None = None,
        filter: dict | None = None,
        query: str | None = None,
        field: str | None = None,
        regex: bool = False,
        case_insensitive: bool = False,
        context: int = 2,
        max_matches: int = 50,
        max_docs: int = 50,
        search_after: list | None = None,
    ) -> dict:
        """Lines matching `pattern` in the documents' text, with `context`
        lines around each (max 10), like `grep -n -C`: in each file's
        `lines`, `12:` marks a match, `13-` context and `--` a gap.
        `pattern` is a fixed string unless `regex` (RE2: no backreferences
        or look-around).

        Scope with `path_glob` ("/src/**/*.py") and `filter`. Documents are
        scanned in path order, `max_docs` per call; if the result has
        `next_search_after`, call again with it to scan the rest. With
        `query`, only the top `max_docs` BM25 hits for it are scanned: fast
        on a large index, but lines in documents that don't match the query
        are missed. Up to `max_matches` lines are shown; `match_count` is
        each file's full total."""
        return await _tools().grep(
            pattern, index, path_glob, filter, query, field, regex, case_insensitive,
            context, max_matches, max_docs, search_after,
        )

    @tool(SCOPE_READ, READ_ONLY, title="Count documents")
    async def count(filter: dict | None = None, query: str = "", index: str | None = None) -> dict:
        """The exact number of documents matching `query` and `filter`."""
        return await _tools().count(filter, query, index)

    @tool(SCOPE_READ, READ_ONLY, title="Aggregate documents")
    async def aggregate(
        aggs: dict, filter: dict | None = None, query: str = "", index: str | None = None
    ) -> dict:
        """Aggregations over the matching documents, Elasticsearch-style:
        {"by_type": {"terms": {"field": "type"}}}, range, date_histogram,
        stats, cardinality, ..."""
        return await _tools().aggregate(aggs, filter, query, index)

    @tool(SCOPE_READ, READ_ONLY, title="List branches")
    async def list_branches(index: str | None = None) -> dict:
        """The index's copy-on-write branches."""
        return await _tools().list_branches(index)

    @tool(SCOPE_READ, READ_ONLY, title="Show account")
    async def account() -> dict:
        """The caller's tenant, plan and account standing (`state`: active,
        past_due, read_only, suspended, ...)."""
        return await _tools().account()

    @tool(SCOPE_READ, READ_ONLY, title="List indexes")
    async def list_indexes() -> dict:
        """The caller's indexes and their document counts."""
        return await _tools().list_indexes()

    @tool(SCOPE_BILLING, READ_ONLY, title="Show usage")
    async def usage() -> dict:
        """Metered usage this billing period, in total and per index."""
        return await _tools().usage()

    @tool(SCOPE_BILLING, {**READ_ONLY, "openWorldHint": True}, title="Get billing link")
    async def billing_link(kind: str = "auto", return_url: str | None = None) -> dict:
        """A link for the user to open, never to follow yourself: `checkout`
        (add a payment method or upgrade), `portal` (invoices, cards,
        cancel), or `auto` (the portal once there is a billing customer,
        else checkout)."""
        return await _tools().billing_link(kind, return_url)

    if allow_writes:

        @tool(SCOPE_WRITE, WRITES, title="Create branch")
        async def branch(name: str, index: str | None = None) -> dict:
            """Create a copy-on-write branch `name` of the index: instant,
            copies nothing, and later writes to it leave the parent
            unchanged. Needs an admin key."""
            return await _tools().branch(name, index)

        @tool(SCOPE_WRITE, DESTRUCTIVE, title="Index documents")
        async def index_documents(
            documents: list[dict],
            index: str | None = None,
            keyword_fields: list[str] | None = None,
            flush: bool = True,
        ) -> dict:
            """Upsert documents, each {"id": "...", "fields": {"title": "...",
            "path": "/a/b.txt", "year": 2024}}. Strings are full text unless
            listed in `keyword_fields` (exact-match; `path` always is).
            Replaces any document with the same id. Creates the index if it
            does not exist."""
            return await _tools().index_documents(documents, index, keyword_fields, flush)

        @tool(SCOPE_WRITE, WRITES, title="Create index")
        async def create_index(index: str, schema: dict | None = None) -> dict:
            """Create an empty index. `schema` is optional: field types are
            inferred from the first documents written, e.g.
            {"fields": {"title": {"type": "Text"}, "tag": {"type": "Keyword"}}}."""
            return await _tools().create_index(index, schema)

        @tool(SCOPE_WRITE, DESTRUCTIVE, title="Delete index")
        async def delete_index(index: str) -> dict:
            """Permanently delete the index and every document in it. Confirm
            with the user first; this cannot be undone."""
            return await _tools().delete_index(index)

        # A new key outlives the OAuth grant and may carry billing access, so
        # minting one needs both scopes.
        @tool((SCOPE_WRITE, SCOPE_BILLING), WRITES, title="Create API key")
        async def create_api_key(
            description: str = "",
            scopes: list[str] | None = None,
            indexes: list[str] | None = None,
            expires_at: int | None = None,
        ) -> dict:
            """Mint an API key for this account, e.g. for an app or CI.
            `scopes` from read, write, admin (default read); `indexes` limits
            it to those; `expires_at` is Unix seconds. The secret (`api_key`)
            is shown once: hand it to the user and do not repeat it later."""
            return await _tools().create_api_key(description, scopes, indexes, expires_at)

    if ingest_manager is not None:

        @tool(SCOPE_READ, READ_ONLY, title="Check ingest status")
        async def ingest_status(job_id: str) -> dict:
            """Report per-file progress and errors for an upload ingest job
            started by `upload_files`."""
            tenant, _ = await _caller_identity(_tools(), default_tenant)
            # boto3 (S3/SQS) is blocking: off the event loop.
            return await anyio.to_thread.run_sync(
                functools.partial(ingest_manager.get_status, tenant=tenant, job_id=job_id)
            )

        if allow_writes:

            @tool(SCOPE_WRITE, WRITES, title="Upload files")
            async def upload_files(
                files: list[dict],
                index: str | None = None,
                per_page: bool = False,
                force: bool = False,
            ) -> dict:
                """Request signed S3 PUT URLs (15-minute expiry, size-capped)
                and ready-to-run `curl` commands to upload local PDF, DOCX,
                HTML or text files into a hosted index. Each entry in `files`
                is {"path": "/contracts/a.pdf", "size_bytes": 12345,
                "local_path": "./contracts/a.pdf"} (`size_bytes` and
                `local_path` are optional; passing `size_bytes` enforces the
                exact size in the signed URL). Uploads land under your tenant
                prefix and enqueue a background ingest job; poll progress with
                `ingest_status(job_id)`."""
                active = _tools()
                target_index = active._ns(index)
                tenant, grant = await _caller_identity(active, default_tenant)
                # boto3 (S3/SQS) is blocking: off the event loop.
                return await anyio.to_thread.run_sync(
                    functools.partial(
                        ingest_manager.create_upload_job,
                        tenant=tenant,
                        index=target_index,
                        files=files,
                        grant=grant,
                        per_page=per_page,
                        force=force,
                    )
                )

    @server.custom_route("/healthz", methods=["GET"])
    async def healthz(_request: Any) -> Any:
        from starlette.responses import PlainTextResponse

        return PlainTextResponse("ok")

    # A person who opens the server's bare URL (it is listed in MCP
    # directories) gets the docs instead of a 404. MCP clients use /mcp and
    # never request /.
    @server.custom_route("/", methods=["GET"])
    async def root(_request: Any) -> Any:
        from starlette.responses import RedirectResponse

        return RedirectResponse(DOCS_URL, status_code=302)

    return server


def _is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _env_list(name: str) -> list[str]:
    return [v.strip() for v in os.environ.get(name, "").split(",") if v.strip()]


def main(argv: list[str] | None = None) -> None:
    from .mcp_hosted import (
        DEFAULT_ISSUER,
        DEFAULT_RESOURCE_URL,
        INTERNAL_TOKEN_ENV,
    )

    parser = argparse.ArgumentParser(prog="kosha-mcp", description=__doc__.splitlines()[0])
    parser.add_argument("--transport", choices=["stdio", "http"], default="stdio")
    parser.add_argument("--host", default="127.0.0.1", help="HTTP bind address")
    parser.add_argument("--port", type=int, default=8765, help="HTTP port")
    parser.add_argument(
        "--namespace",
        "--index",
        dest="namespace",
        default=os.environ.get("KOSHA_NAMESPACE"),
        help="the index a tool call uses when it names none (KOSHA_NAMESPACE)",
    )
    parser.add_argument(
        "--allow-writes",
        action="store_true",
        help="also expose branch, index_documents, create_index, delete_index and "
        "create_api_key (needs a write/admin key); always on with --auth oauth, "
        "where the token's scopes decide",
    )
    parser.add_argument(
        "--allow-remote",
        action="store_true",
        help="allow an HTTP bind beyond loopback with --auth none. The MCP endpoint "
        "then has no authentication of its own and every caller acts with this "
        "server's KOSHA_API_KEY: put an authenticating proxy in front",
    )
    parser.add_argument(
        "--auth",
        choices=["none", "oauth"],
        default="none",
        help="oauth: hosted multi-tenant mode (HTTP only). Each request needs an "
        "access token from --issuer; its grant is swapped for that tenant's key",
    )
    parser.add_argument(
        "--issuer",
        default=os.environ.get("KOSHA_MCP_ISSUER", DEFAULT_ISSUER),
        help="OAuth authorization server (KOSHA_MCP_ISSUER)",
    )
    parser.add_argument(
        "--resource-url",
        default=os.environ.get("KOSHA_MCP_RESOURCE_URL", DEFAULT_RESOURCE_URL),
        help="this server's public URL, the OAuth resource (KOSHA_MCP_RESOURCE_URL)",
    )
    parser.add_argument(
        "--audience",
        action="append",
        default=_env_list("KOSHA_MCP_AUDIENCE") or None,
        help="accepted token audience, repeatable (KOSHA_MCP_AUDIENCE, comma-separated; "
        "default: the resource URL and its host)",
    )
    parser.add_argument(
        "--jwks-url",
        default=os.environ.get("KOSHA_MCP_JWKS_URL"),
        help="the issuer's JWKS (KOSHA_MCP_JWKS_URL; default <issuer>/.well-known/jwks.json)",
    )
    parser.add_argument(
        "--grant-exchange-url",
        default=os.environ.get("KOSHA_MCP_GRANT_EXCHANGE_URL"),
        help="the account service endpoint that swaps a grant for its tenant key "
        "(KOSHA_MCP_GRANT_EXCHANGE_URL; default <issuer>/internal/mcp/grant-key). "
        f"Authenticated with {INTERNAL_TOKEN_ENV}",
    )
    parser.add_argument(
        "--billing-url",
        default=os.environ.get("KOSHA_BILLING_URL"),
        help="billing page for payment_required/quota_exceeded errors when Kosha "
        "cannot start a Checkout (KOSHA_BILLING_URL)",
    )
    parser.add_argument(
        "--upload-bucket",
        default=os.environ.get("KOSHA_UPLOAD_BUCKET"),
        help="S3 bucket for signed file uploads (`upload_files` / `ingest_status`; "
        "KOSHA_UPLOAD_BUCKET)",
    )
    parser.add_argument(
        "--upload-prefix",
        default=os.environ.get("KOSHA_UPLOAD_PREFIX", DEFAULT_UPLOAD_PREFIX),
        help="key prefix inside --upload-bucket (KOSHA_UPLOAD_PREFIX, default ingest/)",
    )
    parser.add_argument(
        "--upload-region",
        default=os.environ.get("KOSHA_UPLOAD_REGION") or os.environ.get("AWS_REGION"),
        help="AWS region for --upload-bucket (KOSHA_UPLOAD_REGION / AWS_REGION)",
    )
    parser.add_argument(
        "--upload-endpoint-url",
        default=os.environ.get("KOSHA_UPLOAD_ENDPOINT_URL"),
        help="custom S3 endpoint URL for --upload-bucket (KOSHA_UPLOAD_ENDPOINT_URL)",
    )
    parser.add_argument(
        "--upload-sqs-queue-url",
        default=os.environ.get("KOSHA_UPLOAD_SQS_QUEUE_URL"),
        help="optional SQS queue URL notified when an upload job is enqueued "
        "(KOSHA_UPLOAD_SQS_QUEUE_URL)",
    )
    parser.add_argument(
        "--upload-max-file-bytes",
        type=int,
        default=int(os.environ.get("KOSHA_UPLOAD_MAX_FILE_BYTES", str(DEFAULT_MAX_FILE_BYTES))),
        help="maximum size in bytes of one uploaded file (KOSHA_UPLOAD_MAX_FILE_BYTES)",
    )
    args = parser.parse_args(argv)

    ingest_manager: IngestJobManager | None = None
    if args.upload_bucket:
        store = S3UploadStore(
            args.upload_bucket,
            region=args.upload_region,
            endpoint_url=args.upload_endpoint_url,
            sqs_queue_url=args.upload_sqs_queue_url,
        )
        ingest_manager = IngestJobManager(
            store,
            prefix=args.upload_prefix,
            max_file_bytes=args.upload_max_file_bytes,
        )

    settings: dict[str, Any] = {"host": args.host, "port": args.port}
    if args.auth == "oauth":
        if args.transport != "http":
            parser.error("--auth oauth needs --transport http")
        from .async_client import AsyncKoshaClient
        from .mcp_hosted import hosted_settings

        try:
            settings.update(
                hosted_settings(
                    issuer=args.issuer,
                    resource_url=args.resource_url,
                    audiences=args.audience,
                    jwks_url=args.jwks_url,
                    grant_exchange_url=args.grant_exchange_url,
                )
            )
        except ValueError as e:
            parser.error(str(e))
        namespace = args.namespace

        def tools_for_key(api_key: str) -> AsyncAgentTools:
            # One client per call, closed when the call ends (oauth_resolver).
            return AsyncAgentTools(
                AsyncKoshaClient(api_key=api_key), namespace=namespace, owns_client=True
            )

        server = build_server(
            None,
            allow_writes=True,
            resolver=oauth_resolver(tools_for_key),
            billing_url=args.billing_url,
            ingest_manager=ingest_manager,
            **settings,
        )
    else:
        if args.transport == "http" and not args.allow_remote and not _is_loopback(args.host):
            parser.error(f"--host {args.host} is not loopback; pass --allow-remote to bind it")
        tools = AsyncAgentTools(namespace=args.namespace)
        server = build_server(
            tools,
            args.allow_writes,
            billing_url=args.billing_url,
            ingest_manager=ingest_manager,
            **settings,
        )
    server.run("streamable-http" if args.transport == "http" else "stdio")


if __name__ == "__main__":
    main()
