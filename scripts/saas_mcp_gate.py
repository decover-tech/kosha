#!/usr/bin/env python3
"""End-to-end MCP gate for a Kosha Cloud cell (#631): verifies OAuth 2.1
protected-resource discovery, 401 enforcement, and (with a bearer token)
authenticated index, search and cleanup over streamable HTTP.

    KOSHA_MCP_URL=https://mcp.getkosha.dev \\
      KOSHA_MCP_TOKEN=<access-token-or-api-key> \\
      python3 scripts/saas_mcp_gate.py

Run alongside ``scripts/saas_checkout_gate.py`` on stage and prod before
opening sign-up. Uses only the standard library.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from typing import Any


def http_call(
    url: str,
    *,
    method: str = "GET",
    headers: dict[str, str] | None = None,
    body: dict[str, Any] | None = None,
    timeout: float = 30.0,
) -> tuple[int, dict[str, str], Any]:
    data = None if body is None else json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = resp.status
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            raw = resp.read()
    except urllib.error.HTTPError as err:
        status = err.code
        resp_headers = {k.lower(): v for k, v in err.headers.items()}
        raw = err.read()
    try:
        parsed = json.loads(raw or b"null")
    except ValueError:
        parsed = raw.decode("utf-8", errors="replace")
    return status, resp_headers, parsed


def mcp_rpc(
    base_url: str,
    token: str | None,
    method: str,
    params: dict[str, Any] | None = None,
    rpc_id: int = 1,
) -> tuple[int, dict[str, str], Any]:
    headers = {
        "accept": "application/json, text/event-stream",
        "content-type": "application/json",
    }
    if token:
        headers["authorization"] = f"Bearer {token}"
    return http_call(
        base_url.rstrip("/") + "/mcp",
        method="POST",
        headers=headers,
        body={"jsonrpc": "2.0", "id": rpc_id, "method": method, "params": params or {}},
    )


def step(n: int, text: str) -> None:
    print(f"[{n}] {text}", flush=True)


def fail(text: str) -> int:
    print(f"FAIL: {text}", file=sys.stderr)
    return 1


def _extract_tool_json(body: Any) -> tuple[bool, Any]:
    if not isinstance(body, dict) or "result" not in body:
        return True, body
    result = body["result"]
    if result.get("isError"):
        return True, result
    if result.get("structuredContent") is not None:
        return False, result["structuredContent"]
    content = result.get("content") or []
    if content and isinstance(content[0], dict) and "text" in content[0]:
        try:
            return False, json.loads(content[0]["text"])
        except ValueError:
            return False, content[0]["text"]
    return False, result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--url",
        default=os.environ.get("KOSHA_MCP_URL", "https://mcp.getkosha.dev"),
        help="base URL of the hosted kosha-mcp service (KOSHA_MCP_URL)",
    )
    parser.add_argument(
        "--issuer",
        default=os.environ.get("KOSHA_MCP_ISSUER", "https://app.getkosha.dev"),
        help="expected OAuth issuer in /.well-known/oauth-protected-resource",
    )
    parser.add_argument(
        "--index",
        default=f"mcp-gate-{int(time.time())}",
        help="temporary index name created and deleted during the authenticated check",
    )
    parser.add_argument(
        "--skip-auth",
        action="store_true",
        help="only run unauthenticated healthz, discovery, and 401 checks",
    )
    args = parser.parse_args(argv)

    base = args.url.rstrip("/")
    local = base.startswith(("http://localhost", "http://127.0.0.1"))
    if not (base.startswith("https://") or local):
        return fail("KOSHA_MCP_URL / --url must be https:// (or http://localhost)")

    status, _, body = http_call(f"{base}/healthz")
    if status != 200 or str(body).strip() != "ok":
        return fail(f"GET /healthz: {status} {body!r}")
    step(1, f"{base}/healthz -> 200 ok")

    status, _, meta = http_call(f"{base}/.well-known/oauth-protected-resource")
    if status != 200 or not isinstance(meta, dict):
        return fail(f"GET /.well-known/oauth-protected-resource: {status} {meta!r}")
    servers = [s.rstrip("/") for s in (meta.get("authorization_servers") or [])]
    if args.issuer.rstrip("/") not in servers:
        return fail(f"expected issuer {args.issuer!r} in authorization_servers {servers!r}")
    step(2, f"protected-resource metadata advertises {args.issuer}")

    status, headers, _ = mcp_rpc(base, None, "tools/list")
    www_auth = headers.get("www-authenticate", "")
    if status != 401 or "oauth-protected-resource" not in www_auth:
        return fail(f"unauthenticated POST /mcp expected 401 with oauth-protected-resource, got {status} {www_auth!r}")
    step(3, "unauthenticated POST /mcp refused with 401 + WWW-Authenticate")

    token = os.environ.get("KOSHA_MCP_TOKEN", "").strip()
    if args.skip_auth:
        print(f"PASS: unauthenticated MCP gate holds on {base}")
        return 0
    if not token:
        return fail("set KOSHA_MCP_TOKEN for authenticated checks (or pass --skip-auth)")

    status, _, body = mcp_rpc(base, token, "tools/list", rpc_id=2)
    if status != 200 or not isinstance(body, dict) or not (body.get("result") or {}).get("tools"):
        return fail(f"authenticated tools/list failed: {status} {body!r}")
    tool_names = {t["name"] for t in body["result"]["tools"]}
    for required in ("search", "index_documents", "create_index", "delete_index", "account"):
        if required not in tool_names:
            return fail(f"tools/list missing expected tool {required!r}")
    step(4, f"authenticated tools/list returned {len(tool_names)} tools")

    try:
        status, _, body = mcp_rpc(
            base,
            token,
            "tools/call",
            {"name": "create_index", "arguments": {"index": args.index}},
            rpc_id=3,
        )
        is_err, payload = _extract_tool_json(body)
        if status != 200 or is_err:
            return fail(f"create_index failed: {status} {payload!r}")

        status, _, body = mcp_rpc(
            base,
            token,
            "tools/call",
            {
                "name": "index_documents",
                "arguments": {
                    "index": args.index,
                    "documents": [
                        {"id": "gate-1", "fields": {"title": "prod mcp gate", "body": "indemnity check"}}
                    ],
                },
            },
            rpc_id=4,
        )
        is_err, payload = _extract_tool_json(body)
        if status != 200 or is_err:
            return fail(f"index_documents failed: {status} {payload!r}")

        status, _, body = mcp_rpc(
            base,
            token,
            "tools/call",
            {"name": "search", "arguments": {"index": args.index, "query": "indemnity"}},
            rpc_id=5,
        )
        is_err, payload = _extract_tool_json(body)
        hits = payload.get("hits") if isinstance(payload, dict) else None
        if status != 200 or is_err or not hits:
            return fail(f"search failed: {status} {payload!r}")
        step(5, f"create_index, index_documents, and search succeeded on {args.index!r}")
    finally:
        mcp_rpc(
            base,
            token,
            "tools/call",
            {"name": "delete_index", "arguments": {"index": args.index}},
            rpc_id=6,
        )

    print(f"PASS: MCP end-to-end gate holds on {base}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
