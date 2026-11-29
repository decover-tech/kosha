"""Unit tests for scripts/saas_mcp_gate.py (#631)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import saas_mcp_gate  # noqa: E402


def test_mcp_gate_full_flow(monkeypatch):
    calls = []

    def fake_http_call(url, *, method="GET", headers=None, body=None, timeout=30.0):
        calls.append((method, url, headers or {}, body))
        if url.endswith("/healthz"):
            return 200, {}, "ok"
        if url.endswith("/.well-known/oauth-protected-resource"):
            return 200, {}, {
                "resource": "https://mcp.getkosha.dev",
                "authorization_servers": ["https://app.getkosha.dev/"],
            }
        if url.endswith("/mcp"):
            auth = (headers or {}).get("authorization")
            if not auth:
                return 401, {"www-authenticate": 'Bearer resource_metadata="https://mcp.getkosha.dev/.well-known/oauth-protected-resource"'}, {}
            m = body["method"]
            if m == "tools/list":
                return 200, {}, {
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "result": {
                        "tools": [
                            {"name": n}
                            for n in ("search", "index_documents", "create_index", "delete_index", "account")
                        ]
                    },
                }
            if m == "tools/call":
                name = body["params"]["name"]
                if name == "search":
                    payload = {"hits": [{"id": "gate-1", "score": 1.0}]}
                else:
                    payload = {"ok": True}
                return 200, {}, {
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "result": {"content": [{"type": "text", "text": json.dumps(payload)}], "isError": False},
                }
        raise AssertionError(f"unexpected call: {method} {url}")

    monkeypatch.setattr(saas_mcp_gate, "http_call", fake_http_call)
    monkeypatch.setenv("KOSHA_MCP_TOKEN", "tok-test")
    rc = saas_mcp_gate.main(["--url", "https://mcp.getkosha.dev", "--index", "gate-idx"])
    assert rc == 0
    # Verify delete_index cleanup was called at the end
    tool_calls = [c[3]["params"]["name"] for c in calls if c[1].endswith("/mcp") and c[3].get("method") == "tools/call"]
    assert tool_calls == ["create_index", "index_documents", "search", "delete_index"]


def test_mcp_gate_fails_when_unauthenticated_is_not_401(monkeypatch):
    def fake_http_call(url, *, method="GET", headers=None, body=None, timeout=30.0):
        if url.endswith("/healthz"):
            return 200, {}, "ok"
        if url.endswith("/.well-known/oauth-protected-resource"):
            return 200, {}, {"authorization_servers": ["https://app.getkosha.dev"]}
        return 200, {}, {}

    monkeypatch.setattr(saas_mcp_gate, "http_call", fake_http_call)
    assert saas_mcp_gate.main(["--url", "https://mcp.getkosha.dev", "--skip-auth"]) == 1
