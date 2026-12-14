"""kosha-mcp (#584, #624-#626): tools, error codes and hosted OAuth mode."""

import asyncio
import json
import time
from types import SimpleNamespace

import pytest

pytest.importorskip("mcp")

from kosha_client import AsyncAgentTools, KoshaRequestError  # noqa: E402
from kosha_client.mcp_server import build_server, error_code  # noqa: E402

READ_TOOLS = [
    "account",
    "aggregate",
    "billing_link",
    "count",
    "filter",
    "glob",
    "grep",
    "list_branches",
    "list_indexes",
    "ls",
    "read",
    "search",
    "semantic_search",
    "usage",
]
WRITE_TOOLS = ["branch", "create_api_key", "create_index", "delete_index", "index_documents"]


class FakeTransport:
    """Async, like AsyncTransport: answers by (method, path); a
    KoshaRequestError value is raised."""

    def __init__(self, routes=None):
        self.calls = []
        self.routes = routes or {}
        self.closed = False

    async def request(self, method, path, body=None, headers=None):  # noqa: ANN001
        self.calls.append((method, path, body))
        answer = self.routes.get((method, path.split("?")[0]))
        if isinstance(answer, Exception):
            raise answer
        if answer is not None:
            return answer
        return {"results": [], "total_hits": 3, "total_hits_relation": "eq"}

    async def aclose(self):
        self.closed = True


def make_tools(routes=None, namespace="docs", owns_client=False):
    tr = FakeTransport(routes)
    client = SimpleNamespace(_transport=tr, aclose=tr.aclose)
    return AsyncAgentTools(client, namespace=namespace, owns_client=owns_client), tr


def server(allow_writes=False, routes=None, **kw):
    tools, tr = make_tools(routes)
    return build_server(tools, allow_writes, **kw), tr


def tool_names(s):
    return sorted(t.name for t in asyncio.run(s.list_tools()))


def call(s, name, args):
    """(is_error, text, structured) of a tool call, as a client sees it."""
    return asyncio.run(_call(s, name, args))


async def _call(s, name, args):
    from mcp.shared.memory import create_connected_server_and_client_session

    async with create_connected_server_and_client_session(s._mcp_server) as client:
        r = await client.call_tool(name, args)
    text = r.content[0].text
    structured = r.structuredContent
    if structured is None and not r.isError:
        structured = json.loads(text)
    return r.isError, text, structured


def api_error(status, code, **extra):
    return KoshaRequestError(status, extra.pop("error", code), {"code": code, **extra})


def test_read_only_tools_by_default():
    s, _ = server()
    assert tool_names(s) == READ_TOOLS
    for t in asyncio.run(s.list_tools()):
        assert t.description, t.name
        assert t.annotations.readOnlyHint is True, t.name


def test_writes_are_opt_in_and_delete_is_destructive():
    s, _ = server(allow_writes=True)
    assert tool_names(s) == sorted(READ_TOOLS + WRITE_TOOLS)
    ann = {t.name: t.annotations for t in asyncio.run(s.list_tools())}
    assert ann["delete_index"].destructiveHint is True
    assert ann["create_index"].destructiveHint is False


def test_every_tool_has_a_title_and_a_safety_hint():
    # The Claude connectors directory rejects tools without a title and a
    # readOnlyHint or destructiveHint, so a new tool must declare both.
    s, _ = server(allow_writes=True, ingest_manager=SimpleNamespace())
    listed = asyncio.run(s.list_tools())
    assert {t.name for t in listed} >= set(READ_TOOLS + WRITE_TOOLS + ["ingest_status", "upload_files"])
    titles = [t.title for t in listed]
    for t in listed:
        assert t.title and t.title.strip(), t.name
        assert t.annotations.title == t.title, t.name
        assert t.annotations.readOnlyHint is True or t.annotations.destructiveHint is not None, t.name
        assert len(t.name) <= 64, t.name
    assert len(set(titles)) == len(titles), "tool titles must be unique"


def test_call_tool_hits_the_api():
    s, tr = server()
    result = asyncio.run(s.call_tool("count", {"filter": {"term": {"type": "nda"}}}))
    content = result[0] if isinstance(result, tuple) else result
    assert json.loads(content[0].text) == {"count": 3, "relation": "eq"}
    assert tr.calls[-1][1] == "v1/namespaces/docs/search"
    assert tr.calls[-1][2]["filter"] == {"term": {"type": "nda"}}


def test_index_argument_overrides_the_default():
    s, tr = server()
    call(s, "search", {"query": "nda", "index": "contracts"})
    assert tr.calls[-1][1] == "v1/namespaces/contracts/search"
    call(s, "search", {"query": "nda"})
    assert tr.calls[-1][1] == "v1/namespaces/docs/search"


def test_account_and_index_tools():
    routes = {
        ("GET", "v1/billing"): {"tenant": "acme", "plan": "free", "state": "active", "invoices": []},
        ("GET", "v1/namespaces"): {"namespaces": [{"name": "docs", "documents": 4, "segments": 1}]},
        ("POST", "v1/namespaces"): {"id": "notes", "created_at": 1},
        ("DELETE", "v1/namespaces/notes"): {"acknowledged": True},
        ("GET", "v1/usage"): {"tenant": "acme", "total": {"queries": 2}},
        ("POST", "v1/billing/portal"): api_error(404, "not_found"),
        ("POST", "v1/billing/checkout"): {"id": "cs_1", "url": "https://checkout.test/cs_1"},
        ("POST", "v1/api-keys"): {"api_key": "sk-new", "key_id": "ab"},
    }
    s, tr = server(allow_writes=True, routes=routes)
    assert call(s, "account", {})[2] == {"tenant": "acme", "plan": "free", "state": "active"}
    assert call(s, "list_indexes", {})[2] == {"indexes": [{"name": "docs", "documents": 4}]}
    assert call(s, "create_index", {"index": "notes"})[2]["index"] == "notes"
    assert tr.calls[-1] == ("POST", "v1/namespaces", {"namespace": "notes"})
    assert call(s, "delete_index", {"index": "notes"})[2] == {"index": "notes", "deleted": True}
    assert call(s, "usage", {})[2]["total"] == {"queries": 2}
    assert tr.calls[-1][1].startswith("v1/usage?from=")
    # auto: no billing customer yet, so the portal 404s and checkout answers.
    assert call(s, "billing_link", {})[2] == {"kind": "checkout", "url": "https://checkout.test/cs_1"}
    out = call(s, "create_api_key", {"scopes": ["read"], "indexes": ["docs"]})[2]
    assert out["api_key"] == "sk-new"
    assert tr.calls[-1][2] == {"description": "", "scopes": ["read"], "namespaces": ["docs"]}
    # An explicit empty list is passed on (the server refuses it), never
    # dropped into a tenant-wide key.
    call(s, "create_api_key", {"indexes": []})
    assert tr.calls[-1][2]["namespaces"] == []


def test_account_with_billing_off():
    s, _ = server(routes={("GET", "v1/billing"): api_error(404, "not_found")})
    assert call(s, "account", {}) == (False, '{\n  "billing": "off"\n}', {"billing": "off"})


def test_payment_required_carries_a_checkout_link():
    routes = {
        ("POST", "v1/namespaces/docs/documents"): api_error(
            402,
            "payment_required",
            error="the account is suspended",
            details={"reason": "suspended", "plan": "pro", "state": "suspended"},
        ),
        ("POST", "v1/billing/checkout"): {"id": "cs_9", "url": "https://checkout.test/cs_9"},
    }
    s, _ = server(allow_writes=True, routes=routes)
    is_error, text, structured = call(
        s, "index_documents", {"documents": [{"id": "1", "fields": {"t": "x"}}]}
    )
    assert is_error
    assert text.startswith("payment_required: the account is suspended")
    assert "https://checkout.test/cs_9" in text
    err = structured["error"]
    assert err["code"] == "payment_required"
    assert err["checkout_url"] == "https://checkout.test/cs_9"
    assert err["state"] == "suspended"


def test_quota_exceeded_has_the_limit_and_an_upgrade_link():
    routes = {
        ("POST", "v1/namespaces"): api_error(
            403, "namespace_quota_exceeded", details={"limit": 3}, limit=3
        ),
        ("POST", "v1/billing/checkout"): api_error(404, "not_found"),
    }
    s, _ = server(allow_writes=True, routes=routes, billing_url="https://app.test/billing")
    is_error, text, structured = call(s, "create_index", {"index": "four"})
    assert is_error and text.startswith("quota_exceeded: ")
    assert structured["error"]["limit"] == 3
    assert structured["error"]["checkout_url"] == "https://app.test/billing"


def test_not_found_and_invalid_query_and_bad_arguments():
    routes = {
        ("POST", "v1/namespaces/nope/search"): api_error(404, "namespace_not_found"),
        ("POST", "v1/namespaces/docs/search"): api_error(400, "invalid_query", error="bad clause"),
    }
    s, _ = server(routes=routes)
    assert call(s, "search", {"query": "x", "index": "nope"})[1].startswith("not_found: ")
    assert call(s, "search", {"query": "x"})[1] == "invalid_query: bad clause"
    is_error, text, _ = call(s, "read", {})
    assert is_error and text.startswith("invalid_argument: read: set exactly one")


@pytest.mark.parametrize(
    "status,code,info,expected",
    [
        (403, "doc_quota_exceeded", {}, "quota_exceeded"),
        (403, "permission_denied", {"reason": "storage_quota_exceeded"}, "quota_exceeded"),
        (413, "payload_too_large", {"details": {"scope": "tenant"}}, "quota_exceeded"),
        (413, "payload_too_large", {"details": {"scope": "pod"}}, "invalid_argument"),
        (403, "permission_denied", {}, "permission_denied"),
        (429, "tenant_qps_exceeded", {"retryable": True}, "rate_limited"),
        (503, "unavailable", {"retryable": True}, "unavailable"),
        (0, None, {}, "unavailable"),
        (409, "already_exists", {}, "already_exists"),
    ],
)
def test_error_codes(status, code, info, expected):
    assert error_code(KoshaRequestError(status, "x", {"code": code, **info})) == expected


def test_http_refuses_a_non_loopback_bind_without_allow_remote(capsys):
    from kosha_client import mcp_server

    with pytest.raises(SystemExit):
        mcp_server.main(["--transport", "http", "--host", "0.0.0.0"])
    assert "--allow-remote" in capsys.readouterr().err
    assert mcp_server._is_loopback("127.0.0.1")
    assert mcp_server._is_loopback("::1")
    assert mcp_server._is_loopback("localhost")
    assert not mcp_server._is_loopback("10.0.0.5")


def test_oauth_needs_http_and_the_internal_token(capsys, monkeypatch):
    from kosha_client import mcp_server

    with pytest.raises(SystemExit):
        mcp_server.main(["--auth", "oauth"])
    assert "--transport http" in capsys.readouterr().err
    monkeypatch.delenv("KOSHA_MCP_INTERNAL_TOKEN", raising=False)
    with pytest.raises(SystemExit):
        mcp_server.main(["--transport", "http", "--auth", "oauth"])
    assert "KOSHA_MCP_INTERNAL_TOKEN" in capsys.readouterr().err


# ── Hosted mode ──────────────────────────────────────────────────────────

jwt = pytest.importorskip("jwt")
pytest.importorskip("cryptography")

ISSUER = "https://app.getkosha.dev"
RESOURCE = "https://mcp.getkosha.dev"


@pytest.fixture(scope="module")
def keypair():
    from cryptography.hazmat.primitives.asymmetric import rsa

    private = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return private, private.public_key()


class FakeExchange:
    def __init__(self, keys):
        self.keys = keys
        self.calls = 0

    def key_for(self, grant):
        from kosha_client.mcp_hosted import GrantRevoked

        self.calls += 1
        if grant not in self.keys:
            raise GrantRevoked(grant)
        return {"api_key": self.keys[grant], "tenant": "t-" + grant}


def token(private, **claims):
    body = {
        "iss": ISSUER,
        "aud": RESOURCE,
        "sub": "user-1",
        "grant": "g1",
        "scope": "kosha:read kosha:write",
        "exp": int(time.time()) + 600,
        **claims,
    }
    return jwt.encode(body, private, algorithm="RS256")


@pytest.fixture
def hosted(keypair):
    from starlette.testclient import TestClient

    from kosha_client.mcp_hosted import JwtGrantVerifier, default_audiences, hosted_settings
    from kosha_client.mcp_server import oauth_resolver

    _, public = keypair
    exchange = FakeExchange({"g1": "sk-tenant-1", "g2": "sk-tenant-2"})
    verifier = JwtGrantVerifier(
        ISSUER, default_audiences(RESOURCE), exchange, key_resolver=lambda _t: public
    )
    keys_seen = []
    transports = []

    def tools_for_key(api_key):
        keys_seen.append(api_key)
        tools, tr = make_tools(
            {
                ("GET", "v1/namespaces"): {"namespaces": [{"name": api_key}]},
                ("POST", "v1/namespaces/docs/documents"): api_error(402, "payment_required"),
                ("POST", "v1/billing/checkout"): {"id": "cs", "url": "https://checkout.test/cs"},
            },
            owns_client=True,
        )
        transports.append(tr)
        return tools

    s = build_server(
        None,
        allow_writes=True,
        resolver=oauth_resolver(tools_for_key),
        host="0.0.0.0",
        **hosted_settings(issuer=ISSUER, resource_url=RESOURCE, verifier=verifier),
    )
    with TestClient(s.streamable_http_app(), base_url="http://mcp.test") as client:
        client.transports = transports
        yield client, keys_seen, exchange


def rpc(client, tok, method="tools/call", params=None):
    headers = {"accept": "application/json, text/event-stream", "content-type": "application/json"}
    if tok is not None:
        headers["authorization"] = f"Bearer {tok}"
    body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}
    return client.post("/mcp", json=body, headers=headers)


def list_indexes(client, tok):
    return rpc(client, tok, params={"name": "list_indexes", "arguments": {}})


def test_protected_resource_metadata(hosted):
    client, _, _ = hosted
    meta = client.get("/.well-known/oauth-protected-resource").json()
    assert meta["resource"].rstrip("/") == RESOURCE
    assert [a.rstrip("/") for a in meta["authorization_servers"]] == [ISSUER]
    assert client.get("/healthz").text == "ok"


def test_root_redirects_a_browser_to_the_docs(hosted):
    client, _, _ = hosted
    r = client.get("/", follow_redirects=False)
    assert r.status_code == 302
    assert r.headers["location"] == "https://getkosha.dev/docs/mcp-and-agents/"


def test_missing_token_gets_401_with_www_authenticate(hosted):
    client, _, _ = hosted
    r = list_indexes(client, None)
    assert r.status_code == 401
    assert "oauth-protected-resource" in r.headers["www-authenticate"]


def test_valid_token_searches_its_own_tenant(hosted, keypair):
    client, keys_seen, exchange = hosted
    private, _ = keypair
    r = list_indexes(client, token(private))
    assert r.status_code == 200, r.text
    result = r.json()["result"]
    assert not result.get("isError")
    out = json.loads(result["content"][0]["text"])
    assert out == {"indexes": [{"name": "sk-tenant-1", "documents": None}]}
    r = list_indexes(client, token(private, grant="g2"))
    out = json.loads(r.json()["result"]["content"][0]["text"])
    assert out["indexes"][0]["name"] == "sk-tenant-2"
    assert keys_seen == ["sk-tenant-1", "sk-tenant-2"]


@pytest.mark.parametrize(
    "claims",
    [
        {"aud": "https://other.example.com"},
        {"exp": int(time.time()) - 3600},
        {"iss": "https://evil.example.com"},
        {"grant": "revoked"},
        {"grant": None},
    ],
)
def test_bad_tokens_get_401(hosted, keypair, claims):
    client, keys_seen, _ = hosted
    private, _ = keypair
    r = list_indexes(client, token(private, **claims))
    assert r.status_code == 401
    assert keys_seen == []


def test_token_signed_by_another_key_gets_401(hosted):
    from cryptography.hazmat.primitives.asymmetric import rsa

    client, _, _ = hosted
    other = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    assert list_indexes(client, token(other)).status_code == 401


def test_hmac_token_gets_401(hosted):
    client, _, _ = hosted
    body = {"iss": ISSUER, "aud": RESOURCE, "grant": "g1", "exp": int(time.time()) + 60}
    assert list_indexes(client, jwt.encode(body, "secret" * 8, algorithm="HS256")).status_code == 401


def test_tool_outside_the_granted_scopes_is_refused(hosted, keypair):
    client, keys_seen, _ = hosted
    private, _ = keypair
    r = rpc(client, token(private), params={"name": "usage", "arguments": {}})
    result = r.json()["result"]
    assert result["isError"]
    assert result["content"][0]["text"].startswith("permission_denied: ")
    assert "kosha:billing" in result["content"][0]["text"]
    assert keys_seen == []


def test_grant_exchange_caches_for_five_minutes(monkeypatch):
    from kosha_client import mcp_hosted

    now = [0.0]
    ex = mcp_hosted.GrantExchange("http://acct.test/x", "internal", clock=lambda: now[0])
    fetched = []

    async def fetch(g):
        fetched.append(g)
        return {"api_key": "sk", "tenant": None}

    monkeypatch.setattr(ex, "_fetch", fetch)
    asyncio.run(ex.key_for("g"))
    now[0] = 299
    asyncio.run(ex.key_for("g"))
    assert fetched == ["g"]
    now[0] = 301
    asyncio.run(ex.key_for("g"))
    assert fetched == ["g", "g"]


def mock_http(monkeypatch, handler):
    """Route mcp_hosted's httpx clients to ``handler`` (httpx.MockTransport)."""
    import httpx

    from kosha_client import mcp_hosted

    monkeypatch.setattr(
        mcp_hosted,
        "_http_client",
        lambda timeout: httpx.AsyncClient(transport=httpx.MockTransport(handler), timeout=timeout),
    )


def test_grant_exchange_wire_format(monkeypatch):
    import httpx

    from kosha_client import mcp_hosted

    sent = []

    def handler(request):
        sent.append(request)
        grant = json.loads(request.content)["grant"]
        if grant == "gone":
            return httpx.Response(410)
        if grant == "boom":
            return httpx.Response(500)
        return httpx.Response(200, json={"api_key": "sk-" + grant, "tenant": "acme"})

    mock_http(monkeypatch, handler)
    ex = mcp_hosted.GrantExchange("http://acct.test/internal/mcp/grant-key", "internal-secret")

    async def scenario():
        assert await ex.key_for("g1") == {"api_key": "sk-g1", "tenant": "acme"}
        with pytest.raises(mcp_hosted.GrantRevoked):
            await ex.key_for("gone")
        with pytest.raises(RuntimeError, match="HTTP 500"):
            await ex.key_for("boom")

    asyncio.run(scenario())
    assert sent[0].headers["authorization"] == "Bearer internal-secret"
    assert sent[0].method == "POST"
    assert str(sent[0].url) == "http://acct.test/internal/mcp/grant-key"


def test_create_api_key_needs_write_and_billing(hosted, keypair):
    client, keys_seen, _ = hosted
    private, _ = keypair
    r = rpc(client, token(private), params={"name": "create_api_key", "arguments": {}})
    result = r.json()["result"]
    assert result["isError"]
    assert result["content"][0]["text"].startswith("permission_denied: ")
    assert "kosha:billing" in result["content"][0]["text"]
    assert keys_seen == []


def test_checkout_link_only_with_billing_scope(hosted, keypair):
    client, _, _ = hosted
    private, _ = keypair
    args = {"name": "index_documents", "arguments": {"documents": [{"id": "1", "fields": {}}]}}
    result = rpc(client, token(private), params=args).json()["result"]
    assert result["isError"]
    assert result["content"][0]["text"].startswith("payment_required: ")
    assert "checkout.test" not in result["content"][0]["text"]
    billing = token(private, scope="kosha:read kosha:write kosha:billing")
    result = rpc(client, billing, params=args).json()["result"]
    assert "https://checkout.test/cs" in result["content"][0]["text"]


def test_issuer_with_trailing_slash_is_accepted(hosted, keypair):
    client, _, _ = hosted
    private, _ = keypair
    assert list_indexes(client, token(private, iss=ISSUER + "/")).status_code == 200


def test_each_hosted_call_closes_its_client(hosted, keypair):
    client, keys_seen, _ = hosted
    private, _ = keypair
    for grant in ("g1", "g2", "g1"):
        assert list_indexes(client, token(private, grant=grant)).status_code == 200
    assert len(client.transports) == 3
    assert all(tr.closed for tr in client.transports)


def jwks_of(public, kid):
    from jwt.algorithms import RSAAlgorithm

    jwk = json.loads(RSAAlgorithm.to_jwk(public))
    return {**jwk, "kid": kid, "use": "sig", "alg": "RS256"}


def signed(private, kid, **claims):
    body = {
        "iss": ISSUER,
        "aud": RESOURCE,
        "grant": "g1",
        "scope": "kosha:read",
        "exp": int(time.time()) + 600,
        **claims,
    }
    return jwt.encode(body, private, algorithm="RS256", headers={"kid": kid})


def test_async_jwks_caches_refetches_new_keys_and_refuses_on_failure(monkeypatch, keypair):
    import httpx
    from cryptography.hazmat.primitives.asymmetric import rsa

    from kosha_client.mcp_hosted import JwtGrantVerifier, default_audiences

    private, public = keypair
    rotated = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    served = {"keys": [jwks_of(public, "k1")]}
    fetches = []

    def handler(request):
        fetches.append(str(request.url))
        if served is None:
            return httpx.Response(503)
        return httpx.Response(200, json=served)

    mock_http(monkeypatch, handler)
    verifier = JwtGrantVerifier(
        ISSUER,
        default_audiences(RESOURCE),
        FakeExchange({"g1": "sk-tenant-1"}),
        jwks_url="https://app.test/.well-known/jwks.json",
    )

    async def scenario():
        nonlocal served
        ok = await verifier.verify_token(signed(private, "k1"))
        assert ok is not None and ok.api_key == "sk-tenant-1" and ok.tenant == "t-g1"
        assert await verifier.verify_token(signed(private, "k1")) is not None
        assert len(fetches) == 1  # cached
        # A key rotated in since the last fetch: refetched once, then trusted.
        served = {"keys": [jwks_of(public, "k1"), jwks_of(rotated.public_key(), "k2")]}
        assert await verifier.verify_token(signed(rotated, "k2")) is not None
        assert len(fetches) == 2
        # An unknown kid (refetched once, still unknown) and a token with
        # none are refused, never an exception.
        assert await verifier.verify_token(signed(private, "nope")) is None
        assert len(fetches) == 3
        assert await verifier.verify_token(token(private)) is None
        # The JWKS unreachable: refused (401), not an error.
        served = None
        assert await verifier.verify_token(signed(private, "gone")) is None

    asyncio.run(scenario())
    assert fetches[0] == "https://app.test/.well-known/jwks.json"
