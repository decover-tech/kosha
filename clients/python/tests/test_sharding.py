"""Tests for set_shards(ns, n) across sync/async and facade/wire Python clients (P0-2)."""

from __future__ import annotations

import asyncio
import pytest

from kosha_client import AsyncKosha, AsyncKoshaClient, Kosha, KoshaClient
from kosha_client.native import KoshaConfigError
from kosha_client.transport import KoshaRequestError


class ShardsFakeTransport:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, dict | None]] = []
        self.docs: dict[str, int] = {}
        self.shards: dict[str, int] = {}

    def request(self, method: str, path: str, body=None, headers=None):  # noqa: ANN001
        self.calls.append((method, path, body))
        parts = path.split("/")
        ns = parts[2] if len(parts) > 2 else ""
        if path.endswith("/shards"):
            if self.docs.get(ns, 0) > 0:
                raise KoshaRequestError(
                    400,
                    "cannot shard a non-empty namespace",
                    {"code": "invalid_argument", "error": "cannot shard a non-empty namespace"},
                )
            n = body["shards"]
            changed = self.shards.get(ns, 1) != n
            self.shards[ns] = n
            return {"namespace": ns, "shards": n, "changed": changed}
        if path.endswith("/documents"):
            count = len((body or {}).get("documents") or [])
            self.docs[ns] = self.docs.get(ns, 0) + count
            return {"indexed_count": count}
        return {}


class AsyncShardsFakeTransport(ShardsFakeTransport):
    async def request(self, method: str, path: str, body=None, headers=None):  # noqa: ANN001
        return super().request(method, path, body, headers)


def test_set_shards_then_write():
    c = KoshaClient("http://kosha.test", api_key="k", namespace="big")
    t = ShardsFakeTransport()
    c._transport = t

    resp = c.set_shards("big", 8)
    assert resp == {"namespace": "big", "shards": 8, "changed": True}
    # Repeating with the same count is a no-op.
    assert c.namespace("big").set_shards(8)["changed"] is False
    c.namespace("big").upsert([{"id": "1", "fields": [{"name": "body", "field_type": "Text", "value": "hi"}]}])
    assert t.docs["big"] == 1
    assert t.calls[0] == ("POST", "v1/namespaces/big/shards", {"shards": 8})

    # High-level Kosha SDK facade.
    sdk = Kosha("http://kosha.test", api_key="k")
    sdk._t = ShardsFakeTransport()
    assert sdk.set_shards("sdk_ns", 4) == {"namespace": "sdk_ns", "shards": 4, "changed": True}
    sdk.namespace("sdk_ns").upsert({"id": "1", "title": "hello"})
    assert sdk._t.docs["sdk_ns"] == 1


def test_set_shards_on_nonempty_is_400():
    c = KoshaClient("http://kosha.test", api_key="k", namespace="used")
    c._transport = ShardsFakeTransport()
    c.namespace("used").upsert([{"id": "1", "fields": [{"name": "t", "field_type": "Text", "value": "x"}]}])
    with pytest.raises(KoshaRequestError) as exc:
        c.set_shards("used", 4)
    assert exc.value.status_code == 400


def test_set_shards_rejects_invalid_counts():
    c = KoshaClient("http://kosha.test", api_key="k")
    c._transport = ShardsFakeTransport()
    for bad in (0, -1, 257, True, False, "4", 2.5):
        with pytest.raises(KoshaConfigError):
            c.set_shards("big", bad)  # type: ignore[arg-type]
    assert c._transport.calls == []


def test_async_set_shards():
    async def run() -> None:
        ac = AsyncKoshaClient("http://kosha.test", api_key="k")
        ac._transport = AsyncShardsFakeTransport()
        assert await ac.set_shards("big", 8) == {"namespace": "big", "shards": 8, "changed": True}

        sdk = AsyncKosha("http://kosha.test", api_key="k")
        sdk._t = AsyncShardsFakeTransport()
        assert await sdk.set_shards("big2", 4) == {"namespace": "big2", "shards": 4, "changed": True}
        await sdk.namespace("big2").upsert({"id": "1", "text": "ok"})
        with pytest.raises(KoshaRequestError) as exc:
            await sdk.namespace("big2").set_shards(8)
        assert exc.value.status_code == 400

    asyncio.run(run())
