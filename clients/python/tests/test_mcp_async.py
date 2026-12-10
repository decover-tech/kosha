"""kosha-mcp tools run natively async: no worker threads, unbounded by a
thread pool, and identical to the blocking AgentTools they share code with."""

import asyncio
import json
from types import SimpleNamespace

import pytest

from kosha_client import AgentTools, AsyncAgentTools, KoshaRequestError
from kosha_client.agent import _TOOLS


def api_error(status, code):
    return KoshaRequestError(status, code, {"code": code})


def page_of(paths, start, size):
    return {
        "results": [
            {"doc_id": f"d{i}", "score": 1.0, "fields": [{"name": "path", "value": p}]}
            for i, p in enumerate(paths[start : start + size], start)
        ],
        "total_hits": len(paths),
        "total_hits_relation": "eq",
    }


PATHS = [f"/docs/a/{i:03}.txt" for i in range(150)] + ["/docs/top.txt"]


def answer(method, path, body):
    """One scripted Kosha: enough routes to drive every tool, including the
    multi-request ones (ls pages, billing_link falls back, index+flush)."""
    bare = path.split("?")[0]
    if bare == "v1/billing/portal":
        raise api_error(404, "not_found")
    if bare == "v1/billing/checkout":
        return {"url": "https://checkout.test/cs"}
    if bare == "v1/billing":
        return {"tenant": "acme", "plan": "launch", "state": "active", "invoices": []}
    if bare == "v1/namespaces/missing/search":
        raise api_error(404, "namespace_not_found")
    if bare.endswith("/search") and body.get("sort"):
        after = body.get("search_after")
        start = 0 if not after else next(i + 1 for i, p in enumerate(PATHS) if p == after[0])
        return page_of(PATHS, start, body["max_results"])
    if bare.endswith("/read") and "bytes" in body:
        return {"text": f"alpha\nneedle in {body['id']}\nomega", "byte_end": 30, "truncated": False}
    if bare.endswith("/documents"):
        return {"indexed_count": len(body["documents"])}
    if bare == "v1/namespaces" and method == "GET":
        return {"namespaces": [{"name": "docs", "documents": 151}]}
    if bare == "v1/namespaces" and method == "POST":
        return {"id": body["namespace"], "created_at": 1}
    if bare == "v1/usage":
        return {"tenant": "acme", "total": {"queries": 1}}
    return {"results": [], "total_hits": 7, "total_hits_relation": "eq", "aggregations": {"x": 1}}


class SyncFake:
    def __init__(self):
        self.calls = []

    def request(self, method, path, body=None):
        self.calls.append((method, path, body))
        return answer(method, path, body)


class AsyncFake(SyncFake):
    async def request(self, method, path, body=None):  # noqa: D102
        self.calls.append((method, path, body))
        await asyncio.sleep(0)  # a real await point between requests
        return answer(method, path, body)


CASES = [
    ("search", ("indemnity",), {"filter": {"range": {"year": {"gte": 2024}}}}),
    ("semantic_search", ("emb",), {"query": "q", "hybrid": True}),
    ("filter", ({"prefix": {"path": "/docs/"}},), {"sort": [{"path": {"order": "asc"}}]}),
    ("glob", ("/docs/**/*.txt",), {"max_results": 5}),
    ("ls", ("/docs",), {}),
    ("read", (), {"path": "/docs/top.txt", "start_line": 2, "end_line": 4}),
    ("grep", ("needle",), {"path_glob": "/docs/a/*", "max_docs": 3, "context": 1}),
    ("count", ({"term": {"type": "nda"}},), {}),
    ("aggregate", ({"by": {"terms": {"field": "type"}}},), {}),
    ("branch", ("exp",), {}),
    ("list_branches", (), {}),
    ("index_documents", ([{"id": "1", "fields": {"title": "x", "year": 2024}}],), {}),
    ("account", (), {}),
    ("list_indexes", (), {}),
    ("create_index", ("notes",), {}),
    ("delete_index", ("notes",), {}),
    ("billing_link", (), {}),
    ("create_api_key", (), {"scopes": ["read"]}),
]


def test_every_tool_is_covered():
    assert sorted(name for name, _, _ in CASES) == sorted(set(_TOOLS) - {"usage"})


@pytest.mark.parametrize("name,args,kwargs", CASES, ids=[c[0] for c in CASES])
def test_async_tools_match_the_blocking_ones(name, args, kwargs):
    sync_tr, async_tr = SyncFake(), AsyncFake()
    sync_tools = AgentTools(SimpleNamespace(_transport=sync_tr), namespace="docs")
    async_tools = AsyncAgentTools(SimpleNamespace(_transport=async_tr), namespace="docs")
    expected = getattr(sync_tools, name)(*args, **kwargs)
    got = asyncio.run(getattr(async_tools, name)(*args, **kwargs))
    assert got == expected
    assert async_tr.calls == sync_tr.calls
    assert async_tr.calls, "the tool sent no request"


def test_errors_and_recovery_match():
    sync_tools = AgentTools(SimpleNamespace(_transport=SyncFake()), namespace="docs")
    async_tools = AsyncAgentTools(SimpleNamespace(_transport=AsyncFake()), namespace="docs")
    with pytest.raises(KoshaRequestError) as sync_err:
        sync_tools.search("x", "missing")
    with pytest.raises(KoshaRequestError) as async_err:
        asyncio.run(async_tools.search("x", "missing"))
    assert async_err.value.status_code == sync_err.value.status_code == 404
    # billing_link recovers from the portal's 404 inside the tool.
    assert asyncio.run(async_tools.billing_link()) == {
        "kind": "checkout",
        "url": "https://checkout.test/cs",
    }


def test_ls_pages_through_more_than_one_request():
    tr = AsyncFake()
    tools = AsyncAgentTools(SimpleNamespace(_transport=tr), namespace="docs")
    out = asyncio.run(tools.ls("/docs"))
    assert len(tr.calls) == 2  # 151 paths, pages of 100
    assert out["entries"][0] == {"kind": "dir", "name": "a", "path": "/docs/a/", "count": 150}
    assert out["entries"][1]["path"] == "/docs/top.txt"


# ── The server ────────────────────────────────────────────────────────────

mcp = pytest.importorskip("mcp")


class GatedTransport:
    """Holds every search until ``n`` are in flight at once."""

    def __init__(self, n):
        self.n = n
        self.inflight = 0
        self.peak = 0
        self.all_in = asyncio.Event()

    async def request(self, method, path, body=None):
        self.inflight += 1
        self.peak = max(self.peak, self.inflight)
        if self.inflight >= self.n:
            self.all_in.set()
        await self.all_in.wait()
        self.inflight -= 1
        return {"results": [], "total_hits": 1, "total_hits_relation": "eq"}


def test_tool_calls_run_concurrently_on_the_event_loop(monkeypatch):
    """More concurrent calls than anyio's default 40 worker threads, all in
    flight at once, and none of them touches a thread."""
    import anyio.to_thread

    from kosha_client.mcp_server import build_server

    def no_threads(*_a, **_k):
        raise AssertionError("a tool call used a worker thread")

    monkeypatch.setattr(anyio.to_thread, "run_sync", no_threads)
    n = 64

    async def scenario():
        tr = GatedTransport(n)
        tools = AsyncAgentTools(SimpleNamespace(_transport=tr), namespace="docs")
        server = build_server(tools)
        calls = [server.call_tool("count", {"filter": {"term": {"t": str(i)}}}) for i in range(n)]
        results = await asyncio.wait_for(asyncio.gather(*calls), timeout=10)
        return tr.peak, results

    peak, results = asyncio.run(scenario())
    assert peak == n
    for result in results:
        content = result[0] if isinstance(result, tuple) else result
        assert json.loads(content[0].text) == {"count": 1, "relation": "eq"}


def test_cancelling_a_call_propagates_and_closes_its_client():
    from kosha_client.mcp_server import build_server

    closed = []

    class Hanging:
        async def request(self, method, path, body=None):
            await asyncio.Event().wait()  # never answers

        async def aclose(self):
            closed.append(True)

    def resolver(_scopes):
        tr = Hanging()
        client = SimpleNamespace(_transport=tr, aclose=tr.aclose)
        return AsyncAgentTools(client, namespace="docs", owns_client=True), False, True

    async def scenario():
        server = build_server(None, resolver=resolver)
        task = asyncio.ensure_future(server.call_tool("count", {}))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(scenario())
    assert closed == [True]


def test_build_server_refuses_blocking_tools():
    from kosha_client.mcp_server import build_server

    sync_tools = AgentTools(SimpleNamespace(_transport=SyncFake()), namespace="docs")
    with pytest.raises(TypeError, match="AsyncAgentTools"):
        build_server(sync_tools)
