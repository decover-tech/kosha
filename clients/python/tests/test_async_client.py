"""Tests for AsyncKoshaClient, AsyncNamespace, AsyncTransport and sync/async parity (#595).

All async tests execute via ``asyncio.run`` so the suite runs cleanly with bare
``pytest`` (matching ``ci.yml`` and ``release-clients.yml`` with zero extra
test-runner plugins required).
"""

from __future__ import annotations

import asyncio
import datetime
import decimal
import functools
import importlib.util
import json
import os
import socket
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest
from kosha_client import (
    AsyncKoshaClient,
    AsyncNativeNamespace as AsyncNamespace,
    AsyncTransport,
    BulkError,
    KoshaClient,
    KoshaConfigError,
    KoshaRequestError,
    NativeNamespace as Namespace,
)
from kosha_client.transport import Transport

# ── Local HTTP/1.1 test servers ───────────────────────────────────────────────


class ScriptedHTTPServer:
    """HTTP/1.1 server answering from a script of ``(status, body, headers[, delay])``."""

    def __init__(
        self,
        responses: list[tuple],
        *,
        close_after_response: bool = False,
        chunked: bool = False,
    ) -> None:
        self.responses = list(responses)
        self.close_after_response = close_after_response
        self.chunked = chunked
        self.requests: list[tuple[str, str, dict[str, str], bytes]] = []
        self.accepts = 0
        self.active = 0
        self.peak_active = 0
        self.lock = threading.Lock()
        self.first_request_seen = threading.Event()
        parent = self

        class _Server(ThreadingHTTPServer):
            daemon_threads = True

            def get_request(self):
                conn = super().get_request()
                with parent.lock:
                    parent.accepts += 1
                return conn

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def _answer(self):
                close_after = parent.close_after_response
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length else b""
                with parent.lock:
                    parent.active += 1
                    if parent.active > parent.peak_active:
                        parent.peak_active = parent.active
                    parent.requests.append((self.command, self.path, dict(self.headers), raw))
                    n = min(len(parent.requests), len(parent.responses)) - 1
                    entry = parent.responses[n]
                parent.first_request_seen.set()

                try:
                    status, body, headers, *rest = entry
                    if rest and rest[0]:
                        time.sleep(rest[0])
                    if body is None:
                        payload = b""
                    elif isinstance(body, bytes):
                        payload = body
                    elif isinstance(body, str):
                        payload = body.encode("utf-8")
                    else:
                        payload = json.dumps(body).encode("utf-8")

                    self.send_response(status)
                    for k, v in headers.items():
                        self.send_header(k, v)
                    if status in (204, 304):
                        self.end_headers()
                    elif parent.chunked:
                        self.send_header("Transfer-Encoding", "chunked")
                        self.end_headers()
                        half = max(1, len(payload) // 2)
                        for part in (payload[:half], payload[half:]):
                            if not part:
                                continue
                            self.wfile.write(f"{len(part):x};ext=1\r\n".encode("ascii"))
                            self.wfile.write(part + b"\r\n")
                        self.wfile.write(b"0\r\nX-Trailer: done\r\n\r\n")
                    else:
                        self.send_header("Content-Length", str(len(payload)))
                        self.end_headers()
                        if payload:
                            self.wfile.write(payload)
                    self.wfile.flush()
                    if close_after:
                        self.close_connection = True
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass
                finally:
                    with parent.lock:
                        parent.active -= 1

            do_GET = do_POST = do_DELETE = do_PUT = _answer

            def log_message(self, *args):
                pass

        self.server = _Server(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self._thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class AsyncControllableServer:
    """Asyncio HTTP/1.1 server with per-request handlers and connection EOF tracking."""

    def __init__(self, handler):
        self._handler = handler
        self._server: asyncio.AbstractServer | None = None
        self._client_tasks: set[asyncio.Task[Any]] = set()
        self.port = 0
        self.url = ""
        self.accepts = 0
        self.closed_connections = 0
        self.active_requests = 0
        self.peak_requests = 0
        self.requests: list[tuple[str, str, dict[str, str], bytes]] = []
        self.connection_closed_event = asyncio.Event()

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._on_client, "127.0.0.1", 0)
        sock = self._server.sockets[0]
        self.port = sock.getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}"

    async def stop(self) -> None:
        for task in list(self._client_tasks):
            if not task.done():
                task.cancel()
        if self._client_tasks:
            await asyncio.gather(*list(self._client_tasks), return_exceptions=True)
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _on_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        current = asyncio.current_task()
        if current is not None:
            self._client_tasks.add(current)
        self.accepts += 1
        try:
            while True:
                line = await reader.readline()
                if not line:
                    break
                parts = line.decode("latin-1").strip().split(" ", 2)
                if len(parts) < 2:
                    break
                method, path = parts[0], parts[1]
                headers: dict[str, str] = {}
                while True:
                    hline = await reader.readline()
                    if not hline or hline in (b"\r\n", b"\n"):
                        break
                    if b":" in hline:
                        k, v = hline.decode("latin-1").split(":", 1)
                        headers[k.strip().lower()] = v.strip()
                length = int(headers.get("content-length") or 0)
                body = await reader.readexactly(length) if length else b""
                self.requests.append((method, path, headers, body))
                self.active_requests += 1
                if self.active_requests > self.peak_requests:
                    self.peak_requests = self.active_requests
                try:
                    status, resp_headers, resp_body, close_after = await self._handler(
                        method, path, headers, body
                    )
                finally:
                    self.active_requests -= 1
                payload = (
                    resp_body.encode()
                    if isinstance(resp_body, str)
                    else json.dumps(resp_body).encode()
                )
                head_lines = [f"HTTP/1.1 {status} OK", f"Content-Length: {len(payload)}"]
                for k, v in resp_headers.items():
                    head_lines.append(f"{k}: {v}")
                head_lines.append("Content-Type: application/json")
                writer.write(("\r\n".join(head_lines) + "\r\n\r\n").encode("latin-1") + payload)
                await writer.drain()
                if close_after:
                    break
        except (
            asyncio.CancelledError,
            asyncio.IncompleteReadError,
            ConnectionResetError,
            BrokenPipeError,
            OSError,
        ):
            pass
        finally:
            if current is not None:
                self._client_tasks.discard(current)
            self.closed_connections += 1
            self.connection_closed_event.set()
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass


@pytest.fixture
def serve():
    servers: list[ScriptedHTTPServer] = []

    def make(*responses, **kwargs) -> ScriptedHTTPServer:
        s = ScriptedHTTPServer(list(responses), **kwargs)
        servers.append(s)
        return s

    yield make
    for s in servers:
        s.close()


def _sync_transport(url: str, **kw: Any) -> Transport:
    kw.setdefault("base_delay_ms", 5)
    kw.setdefault("max_delay_ms", 20)
    return Transport(url, api_key="sk-test", **kw)


def _async_transport(url: str, **kw: Any) -> AsyncTransport:
    kw.setdefault("base_delay_ms", 5)
    kw.setdefault("max_delay_ms", 20)
    return AsyncTransport(url, api_key="sk-test", **kw)


def _err(code: str, retryable: bool, **extra: Any) -> dict[str, Any]:
    return {
        "error": f"{code} happened",
        "code": code,
        "retryable": retryable,
        "request_id": "req-1",
        **extra,
    }


def _native_doc(i: int, tag: str | None = None) -> dict[str, Any]:
    fields = [{"name": "title", "field_type": "Text", "value": f"title {i}"}]
    if tag is not None:
        fields.append({"name": "tag", "field_type": "Keyword", "value": tag})
    return {"id": f"d{i:04d}", "fields": fields}


def _closed_local_port() -> int:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


# ── 1. Nonblocking event-loop behavior ────────────────────────────────────────


def test_delayed_http_does_not_block_independent_event_loop_task():
    async def run():
        async def handler(method, path, headers, body):
            await asyncio.sleep(0.25)
            return 200, {}, {"results": [{"doc_id": "d1"}], "total_hits": 1}, False

        srv = AsyncControllableServer(handler)
        await srv.start()
        try:
            ticks = 0

            async def ticker():
                nonlocal ticks
                while True:
                    ticks += 1
                    await asyncio.sleep(0.01)

            async with AsyncKoshaClient(srv.url, api_key="sk-test") as client:
                ns = client.namespace("docs")
                tick_task = asyncio.create_task(ticker())
                try:
                    res = await ns.search({"query_text": "indemnity"})
                finally:
                    tick_task.cancel()
                    await asyncio.gather(tick_task, return_exceptions=True)
            assert res["total_hits"] == 1
            assert ticks >= 10, f"event loop was blocked; only {ticks} ticks ran during 250ms HTTP wait"
        finally:
            await srv.stop()

    asyncio.run(run())


def test_concurrent_requests_run_in_parallel_not_serially():
    async def run():
        async def handler(method, path, headers, body):
            await asyncio.sleep(0.15)
            req = json.loads(body.decode())
            return 200, {}, {"results": [{"doc_id": req["query_text"]}], "total_hits": 1}, False

        srv = AsyncControllableServer(handler)
        await srv.start()
        try:
            async with AsyncKoshaClient(srv.url, api_key="sk-test") as client:
                ns = client.namespace("docs")
                started = time.monotonic()
                results = await asyncio.gather(
                    *(ns.search({"query_text": f"q{i}"}) for i in range(5))
                )
                elapsed = time.monotonic() - started
            assert [r["results"][0]["doc_id"] for r in results] == [f"q{i}" for i in range(5)]
            assert srv.peak_requests >= 3
            assert elapsed < 0.55, f"expected parallel execution <0.55s, took {elapsed:.3f}s"
        finally:
            await srv.stop()

    asyncio.run(run())


# ── 2. Cancellation safety (requests, backoff, iterators, bulk, ping) ─────────


def test_cancel_in_flight_request_aborts_socket_and_prevents_retries():
    async def run():
        request_started = asyncio.Event()

        async def handler(method, path, headers, body):
            request_started.set()
            await asyncio.sleep(10.0)
            return 200, {}, {"results": []}, False

        srv = AsyncControllableServer(handler)
        await srv.start()
        try:
            async with AsyncKoshaClient(
                srv.url, api_key="sk-test", max_retries=3, base_delay_ms=5
            ) as client:
                ns = client.namespace("docs")
                task = asyncio.create_task(ns.search({"query_text": "slow"}))
                await asyncio.wait_for(request_started.wait(), timeout=2.0)
                started = time.monotonic()
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                elapsed = time.monotonic() - started
                assert elapsed < 0.5
                assert client._transport.active_connections == 0
                assert client._transport.idle_connections == 0
                await asyncio.sleep(0.05)
                assert len(srv.requests) == 1
        finally:
            await srv.stop()

    asyncio.run(run())


def test_cancel_during_retry_backoff_prevents_later_attempts():
    async def run():
        first_returned = asyncio.Event()

        async def handler(method, path, headers, body):
            first_returned.set()
            return 503, {}, _err("unavailable", True, retry_after_ms=5000), False

        srv = AsyncControllableServer(handler)
        await srv.start()
        try:
            async with AsyncKoshaClient(
                srv.url, api_key="sk-test", max_retries=3, total_budget_ms=20000
            ) as client:
                task = asyncio.create_task(client.list_namespaces())
                await asyncio.wait_for(first_returned.wait(), timeout=2.0)
                await asyncio.sleep(0.05)
                started = time.monotonic()
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                assert time.monotonic() - started < 0.5
                await asyncio.sleep(0.05)
                assert len(srv.requests) == 1
                assert client._transport.active_connections == 0
        finally:
            await srv.stop()

    asyncio.run(run())


def test_cancel_during_search_all_stops_paging_and_releases_resources():
    async def run():
        page2_started = asyncio.Event()

        async def handler(method, path, headers, body):
            req = json.loads(body.decode())
            if "search_after" not in req:
                return 200, {}, {"results": [{"doc_id": "d1"}, {"doc_id": "d2"}]}, False
            page2_started.set()
            await asyncio.sleep(10.0)
            return 200, {}, {"results": [{"doc_id": "d3"}]}, False

        srv = AsyncControllableServer(handler)
        await srv.start()
        try:
            async with AsyncKoshaClient(srv.url, api_key="sk-test", max_retries=3) as client:
                ns = client.namespace("docs")
                it = ns.search_all({"query_text": ""}, page_size=2)
                seen: list[str] = []

                async def consume():
                    async for hit in it:
                        seen.append(hit["doc_id"])

                task = asyncio.create_task(consume())
                await asyncio.wait_for(page2_started.wait(), timeout=2.0)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                assert seen == ["d1", "d2"]
                assert client._transport.active_connections == 0
                # Cancelled iterator must not fetch another page if stepped again.
                with pytest.raises(StopAsyncIteration):
                    await it.__anext__()
                await asyncio.sleep(0.05)
                assert len(srv.requests) == 2
        finally:
            await srv.stop()

    asyncio.run(run())


def test_search_all_aclose_and_context_manager_prevent_later_fetches():
    async def run():
        async def handler(method, path, headers, body):
            req = json.loads(body.decode())
            if "search_after" not in req:
                return 200, {}, {"results": [{"doc_id": "d1"}, {"doc_id": "d2"}]}, False
            return 200, {}, {"results": [{"doc_id": "d3"}]}, False

        srv = AsyncControllableServer(handler)
        await srv.start()
        try:
            async with AsyncKoshaClient(srv.url, api_key="sk-test") as client:
                ns = client.namespace("docs")
                async with ns.search_all({"query_text": ""}, page_size=2) as stream:
                    first = await stream.__anext__()
                    assert first["doc_id"] == "d1"
                # Closed by context manager exit: no further hits or page fetches.
                with pytest.raises(StopAsyncIteration):
                    await stream.__anext__()
                assert len(srv.requests) == 1
        finally:
            await srv.stop()

    asyncio.run(run())


def test_cancel_during_bulk_index_aborts_inflight_batches_and_stops_dispatch():
    async def run():
        first_batch_started = asyncio.Event()

        async def handler(method, path, headers, body):
            first_batch_started.set()
            await asyncio.sleep(10.0)
            req = json.loads(body.decode())
            return 200, {}, {"indexed_count": len(req["documents"])}, False

        srv = AsyncControllableServer(handler)
        await srv.start()
        try:
            async with AsyncKoshaClient(srv.url, api_key="sk-test", max_retries=3) as client:
                ns = client.namespace("docs")
                docs = [_native_doc(i) for i in range(20)]
                task = asyncio.create_task(
                    ns.bulk_index(docs, max_docs_per_batch=2, concurrency=2)
                )
                await asyncio.wait_for(first_batch_started.wait(), timeout=2.0)
                await asyncio.sleep(0.05)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                assert client._transport.active_connections == 0
                sent_at_cancel = len(srv.requests)
                assert sent_at_cancel <= 2
                await asyncio.sleep(0.05)
                assert len(srv.requests) == sent_at_cancel
        finally:
            await srv.stop()

    asyncio.run(run())


def test_ping_propagates_cancellation_and_returns_false_on_error():
    async def run():
        started = asyncio.Event()

        async def handler(method, path, headers, body):
            started.set()
            await asyncio.sleep(10.0)
            return 200, {}, {"status": "ok"}, False

        srv = AsyncControllableServer(handler)
        await srv.start()
        try:
            async with AsyncKoshaClient(srv.url, api_key="sk-test") as client:
                task = asyncio.create_task(client.ping())
                await asyncio.wait_for(started.wait(), timeout=2.0)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
        finally:
            await srv.stop()

        port = _closed_local_port()
        async with AsyncKoshaClient(
            f"http://127.0.0.1:{port}", api_key="sk-test", max_retries=1
        ) as client:
            assert await client.ping() is False

    asyncio.run(run())


# ── 3. Lifecycle & connection cleanup ─────────────────────────────────────────


def test_keepalive_reuses_connection_and_aclose_releases_all_connections():
    async def run():
        async def handler(method, path, headers, body):
            req = json.loads(body.decode()) if body else None
            return 200, {}, {"path": path, "body": req}, False

        srv = AsyncControllableServer(handler)
        await srv.start()
        try:
            client = AsyncKoshaClient(srv.url, api_key="sk-test")
            ns = client.namespace("docs")
            for i in range(10):
                res = await ns.search({"query_text": f"q{i}"})
                assert res["body"]["query_text"] == f"q{i}"
            assert srv.accepts == 1
            assert client._transport.idle_connections == 1
            assert client._transport.active_connections == 0
            assert not client.is_closed

            await client.aclose()
            assert client.is_closed
            assert client._transport.idle_connections == 0
            assert client._transport.active_connections == 0
            await asyncio.wait_for(srv.connection_closed_event.wait(), timeout=2.0)
            assert srv.closed_connections == 1

            # Idempotent second close.
            await client.aclose()
            assert client.is_closed
        finally:
            await srv.stop()

    asyncio.run(run())


def test_async_context_manager_closes_on_normal_exit_and_exception():
    async def run():
        async def handler(method, path, headers, body):
            return 200, {}, {"namespaces": []}, False

        srv = AsyncControllableServer(handler)
        await srv.start()
        try:
            async with AsyncKoshaClient(srv.url, api_key="sk-test") as client:
                await client.list_namespaces()
                assert client._transport.idle_connections == 1
            assert client.is_closed
            assert client._transport.idle_connections == 0

            with pytest.raises(ValueError, match="boom"):
                async with AsyncKoshaClient(srv.url, api_key="sk-test") as failing_client:
                    await failing_client.list_namespaces()
                    assert failing_client._transport.idle_connections == 1
                    raise ValueError("boom")
            assert failing_client.is_closed
            assert failing_client._transport.idle_connections == 0
        finally:
            await srv.stop()

    asyncio.run(run())


def test_closed_client_rejects_requests_and_reentry():
    async def run():
        async def handler(method, path, headers, body):
            return 200, {}, {"namespaces": []}, False

        srv = AsyncControllableServer(handler)
        await srv.start()
        try:
            client = AsyncKoshaClient(srv.url, api_key="sk-test")
            await client.aclose()
            with pytest.raises(RuntimeError, match="closed"):
                await client.list_namespaces()
            with pytest.raises(RuntimeError, match="closed"):
                async with client:
                    pass
            assert srv.requests == []
        finally:
            await srv.stop()

    asyncio.run(run())


def test_aclose_during_retry_backoff_prevents_further_attempts():
    async def run():
        first_seen = asyncio.Event()

        async def handler(method, path, headers, body):
            first_seen.set()
            return 503, {}, _err("unavailable", True, retry_after_ms=150), False

        srv = AsyncControllableServer(handler)
        await srv.start()
        try:
            client = AsyncKoshaClient(srv.url, api_key="sk-test", max_retries=3)
            task = asyncio.create_task(client.list_namespaces())
            await asyncio.wait_for(first_seen.wait(), timeout=2.0)
            await asyncio.sleep(0.03)
            await client.aclose()
            with pytest.raises(RuntimeError, match="closed"):
                await task
            assert len(srv.requests) == 1
        finally:
            await srv.stop()

    asyncio.run(run())


# ── 4. Shared error / retry / serialization parity (sync vs async) ────────────


def test_sync_and_async_retry_after_honoured_parity(serve):
    s_sync = serve((429, {"error": "slow down"}, {"Retry-After": "1"}), (200, {"results": []}, {}))
    s_async = serve((429, {"error": "slow down"}, {"Retry-After": "1"}), (200, {"results": []}, {}))

    t0 = time.monotonic()
    sync_out = _sync_transport(s_sync.url).request("POST", "v1/namespaces/n/search", {"query_text": ""})
    sync_elapsed = time.monotonic() - t0

    async def run_async():
        async with _async_transport(s_async.url) as t:
            return await t.request("POST", "v1/namespaces/n/search", {"query_text": ""})

    t1 = time.monotonic()
    async_out = asyncio.run(run_async())
    async_elapsed = time.monotonic() - t1

    assert sync_out == async_out == {"results": []}
    assert len(s_sync.requests) == len(s_async.requests) == 2
    assert sync_elapsed >= 0.95 and async_elapsed >= 0.95


def test_sync_and_async_quota_429_not_retried_parity(serve):
    payload = _err("namespace_quota_exceeded", False)
    s_sync = serve((429, payload, {}))
    s_async = serve((429, payload, {}))

    with pytest.raises(KoshaRequestError) as sync_e:
        _sync_transport(s_sync.url).request("POST", "v1/namespaces/n/search", {})

    async def run_async():
        async with _async_transport(s_async.url) as t:
            await t.request("POST", "v1/namespaces/n/search", {})

    with pytest.raises(KoshaRequestError) as async_e:
        asyncio.run(run_async())

    for e in (sync_e.value, async_e.value):
        assert e.status_code == 429
        assert e.code == "namespace_quota_exceeded"
        assert e.retryable is False
        assert e.request_id == "req-1"
        assert e.attempts == 1
    assert len(s_sync.requests) == len(s_async.requests) == 1


def test_sync_and_async_bare_503_backoff_then_succeed_parity(serve):
    script = [
        (503, {"error": "unavailable"}, {}),
        (503, {"error": "unavailable"}, {}),
        (200, {"status": "flushed"}, {}),
    ]
    s_sync = serve(*script)
    s_async = serve(*script)

    sync_res = _sync_transport(s_sync.url).request("POST", "v1/namespaces/n/flush", {})

    async def run_async():
        async with _async_transport(s_async.url) as t:
            return await t.request("POST", "v1/namespaces/n/flush", {})

    async_res = asyncio.run(run_async())
    assert sync_res == async_res == {"status": "flushed"}
    assert len(s_sync.requests) == len(s_async.requests) == 3


def test_sync_and_async_long_retry_after_gives_up_immediately_parity(serve):
    s_sync = serve((429, {"error": "later"}, {"Retry-After": "120"}))
    s_async = serve((429, {"error": "later"}, {"Retry-After": "120"}))

    with pytest.raises(KoshaRequestError) as se:
        _sync_transport(s_sync.url).request("GET", "v1/namespaces")

    async def run_async():
        async with _async_transport(s_async.url) as t:
            await t.request("GET", "v1/namespaces")

    started = time.monotonic()
    with pytest.raises(KoshaRequestError) as ae:
        asyncio.run(run_async())

    assert time.monotonic() - started < 1.0
    assert se.value.retry_after_ms == ae.value.retry_after_ms == 120000
    assert se.value.attempts == ae.value.attempts == 1
    assert len(s_sync.requests) == len(s_async.requests) == 1


def test_sync_and_async_body_delay_wins_over_header_parity(serve):
    script = [
        (429, _err("tenant_qps_exceeded", True, retry_after_ms=30), {"Retry-After": "120"}),
        (200, {"namespaces": []}, {}),
    ]
    s_sync = serve(*script)
    s_async = serve(*script)

    assert _sync_transport(s_sync.url).request("GET", "v1/namespaces") == {"namespaces": []}

    async def run_async():
        async with _async_transport(s_async.url) as t:
            return await t.request("GET", "v1/namespaces")

    started = time.monotonic()
    assert asyncio.run(run_async()) == {"namespaces": []}
    assert time.monotonic() - started < 1.0
    assert len(s_sync.requests) == len(s_async.requests) == 2


def test_sync_and_async_total_budget_stops_retries_parity(serve):
    s_sync = serve((503, _err("unavailable", True, retry_after_ms=500), {}))
    s_async = serve((503, _err("unavailable", True, retry_after_ms=500), {}))

    with pytest.raises(KoshaRequestError) as se:
        _sync_transport(s_sync.url, total_budget_ms=200).request("GET", "v1/namespaces")

    async def run_async():
        async with _async_transport(s_async.url, total_budget_ms=200) as t:
            await t.request("GET", "v1/namespaces")

    with pytest.raises(KoshaRequestError) as ae:
        asyncio.run(run_async())

    assert se.value.attempts == ae.value.attempts == 1
    assert len(s_sync.requests) == len(s_async.requests) == 1


def test_sync_and_async_502_and_outcome_unknown_idempotency_parity(serve):
    unknown_true = _err("unavailable", True, details={"outcome": "unknown"}, retry_after_ms=5)
    unknown_false = _err("unavailable", False, details={"outcome": "unknown"}, retry_after_ms=5)

    for status, body, method, path, rni, expected_attempts in [
        (502, {"error": "bad gateway"}, "POST", "v1/namespaces", False, 1),
        (502, {"error": "bad gateway"}, "GET", "v1/namespaces", False, 3),
        (503, unknown_true, "POST", "v1/namespaces", False, 1),
        (503, unknown_true, "POST", "v1/namespaces", True, 3),
        (503, unknown_false, "POST", "v1/namespaces/n/flush", False, 3),
    ]:
        s_sync = serve((status, body, {}))
        s_async = serve((status, body, {}))
        with pytest.raises(KoshaRequestError) as se:
            _sync_transport(s_sync.url, retry_non_idempotent=rni).request(method, path, {})

        async def run_async(url=s_async.url, m=method, p=path, opt=rni):
            async with _async_transport(url, retry_non_idempotent=opt) as t:
                await t.request(m, p, {})

        with pytest.raises(KoshaRequestError) as ae:
            asyncio.run(run_async())

        assert se.value.attempts == ae.value.attempts == expected_attempts
        assert len(s_sync.requests) == len(s_async.requests) == expected_attempts


def test_sync_and_async_timeout_idempotency_and_retry_on_timeout_parity(serve):
    s_sync = serve((200, {}, {}, 0.4))
    s_async = serve((200, {}, {}, 0.4))

    cases = [
        ("POST", "v1/namespaces", {"namespace": "a"}, {}, 1),
        ("POST", "v1/namespaces/a/search", {}, {"max_retries": 2}, 2),
        ("POST", "v1/namespaces", {"namespace": "a"}, {"max_retries": 2, "retry_non_idempotent": True}, 2),
        ("POST", "v1/namespaces/a/search", {}, {"max_retries": 2, "retry_on_timeout": False}, 1),
    ]
    for method, path, body, opts, expected_attempts in cases:
        with pytest.raises(KoshaRequestError) as se:
            _sync_transport(s_sync.url, timeout=0.08, **opts).request(method, path, body)

        async def run_async(m=method, p=path, b=body, o=opts):
            async with _async_transport(s_async.url, timeout=0.08, **o) as t:
                await t.request(m, p, b)

        with pytest.raises(KoshaRequestError) as ae:
            asyncio.run(run_async())

        assert se.value.status_code == ae.value.status_code == 0
        assert se.value.attempts == ae.value.attempts == expected_attempts


def test_sync_and_async_refused_connection_retried_for_any_op_parity():
    port = _closed_local_port()
    url = f"http://127.0.0.1:{port}"

    with pytest.raises(KoshaRequestError) as se:
        _sync_transport(url).request("POST", "v1/namespaces", {"namespace": "a"})

    async def run_async(retry_on_timeout: bool = True):
        async with _async_transport(url, retry_on_timeout=retry_on_timeout) as t:
            await t.request("POST", "v1/namespaces", {"namespace": "a"})

    with pytest.raises(KoshaRequestError) as ae:
        asyncio.run(run_async(True))

    assert se.value.status_code == ae.value.status_code == 0
    assert se.value.attempts == ae.value.attempts == 3

    with pytest.raises(KoshaRequestError) as se_off:
        _sync_transport(url, retry_on_timeout=False).request("GET", "v1/namespaces")
    with pytest.raises(KoshaRequestError) as ae_off:
        asyncio.run(run_async(False))
    assert se_off.value.attempts == ae_off.value.attempts == 1


def test_sync_and_async_error_fallbacks_and_non_json_body_parity(serve):
    script = [
        (403, {"error": "nope", "reason": "body_too_large"}, {"X-Request-Id": "hdr-1"}),
        (500, "plain failure", {"Content-Type": "text/plain"}),
    ]
    s_sync = serve(*script)
    s_async = serve(*script)

    st = _sync_transport(s_sync.url, max_retries=1)
    with pytest.raises(KoshaRequestError) as s1:
        st.request("GET", "v1/namespaces")
    with pytest.raises(KoshaRequestError) as s2:
        st.request("GET", "v1/namespaces")

    async def run_async():
        async with _async_transport(s_async.url, max_retries=1) as at:
            errs = []
            for _ in range(2):
                try:
                    await at.request("GET", "v1/namespaces")
                except KoshaRequestError as exc:
                    errs.append(exc)
            return errs

    a1, a2 = asyncio.run(run_async())
    assert (s1.value.code, s1.value.request_id, s1.value.status_code) == (
        a1.code, a1.request_id, a1.status_code
    ) == ("body_too_large", "hdr-1", 403)
    assert (s2.value.code, s2.value.error, s2.value.status_code) == (
        a2.code, a2.error, a2.status_code
    ) == (None, "plain failure", 500)


def test_sync_and_async_json_serialization_wire_bytes_parity(serve):
    """Both transports send identical compact UTF-8 bytes and replay them byte-for-byte."""
    script = [
        (503, {"error": "retry"}, {}),
        (200, {"ok": True}, {}),
    ]
    s_sync = serve(*script)
    s_async = serve(*script)
    payload = {
        "when": datetime.datetime(2026, 5, 1, 12, 30, tzinfo=datetime.timezone.utc),
        "id": uuid.UUID("12345678-1234-5678-1234-567812345678"),
        "amount": decimal.Decimal("19.75"),
        "text": "Tiếng Việt và 日本語",
    }

    _sync_transport(s_sync.url).request("POST", "v1/namespaces/docs/search", payload)

    async def run_async():
        async with _async_transport(s_async.url) as t:
            return await t.request("POST", "v1/namespaces/docs/search", payload)

    assert asyncio.run(run_async()) == {"ok": True}
    assert s_sync.requests[0][3] == s_sync.requests[1][3]
    assert s_async.requests[0][3] == s_async.requests[1][3]
    assert s_sync.requests[0][3] == s_async.requests[0][3]
    assert "Tiếng Việt và 日本語".encode() in s_async.requests[0][3]


# ── 5. HTTP/1.1 protocol edge cases ───────────────────────────────────────────


def test_chunked_transfer_encoding_and_204_empty_response(serve):
    s_chunked = serve((200, {"results": [{"doc_id": "c1"}], "total_hits": 1}, {}), chunked=True)
    s_empty = serve((204, None, {}))

    async def run():
        async with _async_transport(s_chunked.url, max_retries=1) as t1:
            res = await t1.request("POST", "v1/namespaces/docs/search", {"query_text": "hi"})
        async with _async_transport(s_empty.url, max_retries=1) as t2:
            empty = await t2.request("DELETE", "v1/namespaces/docs")
        return res, empty

    res, empty = asyncio.run(run())
    assert res == {"results": [{"doc_id": "c1"}], "total_hits": 1}
    assert empty == {}


def test_stale_pooled_connection_closed_by_peer_is_replaced_and_read_resent():
    async def run():
        close_flag = {"close": False}

        async def handler(method, path, headers, body):
            req = json.loads(body.decode())
            return 200, {}, {"echo": req}, close_flag["close"]

        srv = AsyncControllableServer(handler)
        await srv.start()
        try:
            async with AsyncKoshaClient(srv.url, api_key="sk-test", max_retries=1) as client:
                ns = client.namespace("docs")
                assert (await ns.search({"query_text": "0"}))["echo"] == {"query_text": "0"}
                close_flag["close"] = True
                assert (await ns.search({"query_text": "1"}))["echo"] == {"query_text": "1"}
                close_flag["close"] = False
                # Give server a moment to close socket, then force a stale resend path.
                await asyncio.sleep(0.02)
                assert (await ns.search({"query_text": "2"}))["echo"] == {"query_text": "2"}
            assert srv.accepts == 2
        finally:
            await srv.stop()

    asyncio.run(run())


def test_http_proxy_sends_absolute_uri(serve, monkeypatch):
    s = serve((200, {"proxied": True}, {}))
    monkeypatch.setenv("http_proxy", s.url)
    monkeypatch.delenv("no_proxy", raising=False)
    monkeypatch.delenv("NO_PROXY", raising=False)

    async def run():
        async with _async_transport("http://kosha.example:8080", max_retries=1) as t:
            return await t.request("GET", "v1/namespaces")

    assert asyncio.run(run()) == {"proxied": True}
    assert s.requests[0][1] == "http://kosha.example:8080/v1/namespaces"


# ── 6. Sync & async native documents, query options, pagination & bulk ────────


class _RecordingSyncTransport:
    def __init__(self):
        self.calls: list[tuple[str, str, Any, Any]] = []

    def request(self, method: str, path: str, body: Any = None, headers: Any = None):
        self.calls.append((method, path, json.loads(json.dumps(body)) if body is not None else None, headers))
        if path.endswith("/search"):
            return {"results": [{"doc_id": "d1", "score": 1.0}], "total_hits": 1}
        if path.endswith("/documents") or path.endswith("/replace"):
            return {"indexed_count": len(body["documents"])}
        if path.endswith("/exists"):
            return {"existing": body["ids"]}
        if path.endswith("/delete"):
            return {"deleted": 1}
        return {"ok": True}


class _RecordingAsyncTransport:
    def __init__(self):
        self.calls: list[tuple[str, str, Any, Any]] = []

    async def request(self, method: str, path: str, body: Any = None, headers: Any = None, **kw):
        self.calls.append((method, path, json.loads(json.dumps(body)) if body is not None else None, headers))
        if path.endswith("/search"):
            return {"results": [{"doc_id": "d1", "score": 1.0}], "total_hits": 1}
        if path.endswith("/documents") or path.endswith("/replace"):
            return {"indexed_count": len(body["documents"])}
        if path.endswith("/exists"):
            return {"existing": body["ids"]}
        if path.endswith("/delete"):
            return {"deleted": 1}
        return {"ok": True}

    async def aclose(self) -> None:
        pass


def test_sync_and_async_namespace_crud_and_native_document_parity():
    sync_client = KoshaClient("http://kosha.test", api_key="k", consistency="strong")
    sync_tr = _RecordingSyncTransport()
    sync_client._transport = sync_tr

    async_client = AsyncKoshaClient("http://kosha.test", api_key="k", consistency="strong")
    async_tr = _RecordingAsyncTransport()
    async_client._transport = async_tr

    schema = {"fields": {"title": {"type": "FIELD_TYPE_TEXT", "indexed": True, "stored": True}}}
    docs = [
        {
            "id": "doc-1",
            "fields": [
                {"name": "title", "field_type": "Text", "value": "Master Services Agreement"},
                {"name": "year", "field_type": "Integer", "value": "2026"},
            ],
        }
    ]
    query = {
        "query_text": "indemnity",
        "filter": {"range": {"year": {"gte": "2024"}}},
        "sort": [{"year": {"order": "desc"}}],
        "max_results": 10,
        "source_includes": ["title", "year"],
    }
    delete_body = {"filter": {"term": {"year": "2020"}}}
    read_body = {"id": "doc-1", "field": "title", "lines": {"start": 1, "end": 5}}

    sns = sync_client.namespace("contracts/2026")
    ans = async_client.namespace("contracts/2026")
    assert isinstance(sns, Namespace)
    assert isinstance(ans, AsyncNamespace)
    assert sns.name == ans.name == "contracts/2026"

    sync_results = [
        sync_client.create_namespace("contracts/2026", schema=schema),
        sync_client.list_namespaces(),
        sns.put_schema(schema),
        sns.get_schema(),
        sns.upsert(docs),
        sns.merge(docs),
        sns.search(query, headers={"X-Request-Id": "r-1"}),
        sns.exists(["doc-1"]),
        sns.read(read_body),
        sns.delete_by_query(delete_body),
        sns.flush(),
        sns.stats(),
        sns.branch("staging"),
        sns.list_branches(),
        sync_client.request("GET", "v1/namespaces/contracts%2F2026/stats"),
        sync_client.delete_namespace("contracts/2026"),
    ]

    async def run_async():
        return [
            await async_client.create_namespace("contracts/2026", schema=schema),
            await async_client.list_namespaces(),
            await ans.put_schema(schema),
            await ans.get_schema(),
            await ans.upsert(docs),
            await ans.merge(docs),
            await ans.search(query, headers={"X-Request-Id": "r-1"}),
            await ans.exists(["doc-1"]),
            await ans.read(read_body),
            await ans.delete_by_query(delete_body),
            await ans.flush(),
            await ans.stats(),
            await ans.branch("staging"),
            await ans.list_branches(),
            await async_client.request("GET", "v1/namespaces/contracts%2F2026/stats"),
            await async_client.delete_namespace("contracts/2026"),
        ]

    async_results = asyncio.run(run_async())

    assert sync_results == async_results
    assert sync_tr.calls == async_tr.calls
    # Caller query dict was not mutated when client consistency="strong" was applied.
    assert "consistency" not in query
    search_call = next(c for c in async_tr.calls if c[1].endswith("/search"))
    assert search_call[2]["consistency"] == "strong"
    assert search_call[3] == {"X-Request-Id": "r-1"}


def test_namespace_handles_are_immutable_and_isolated():
    async_client = AsyncKoshaClient("http://kosha.test", api_key="k")
    a = async_client.namespace("alpha")
    b = async_client.namespace("beta")
    assert a.name == "alpha" and b.name == "beta"
    with pytest.raises(AttributeError):
        a.name = "mutated"  # type: ignore[misc]
    for bad in ("", "   "):
        with pytest.raises(KoshaConfigError):
            async_client.namespace(bad)
        with pytest.raises(KoshaConfigError):
            KoshaClient("http://kosha.test", api_key="k").namespace(bad)


class _PagedSearchBackend:
    def __init__(self, docs: list[dict[str, Any]]):
        self.docs = docs
        self.calls: list[tuple[str, str, dict[str, Any]]] = []

    def _run(self, method: str, path: str, body: dict[str, Any]) -> dict[str, Any]:
        self.calls.append((method, path, json.loads(json.dumps(body))))
        keys = [
            (next(iter(e)), -1 if next(iter(e.values())).get("order") == "desc" else 1)
            for e in body["sort"]
        ]

        def value(d, k):
            if k == "_id":
                return d["id"]
            return next((f["value"] for f in d["fields"] if f["name"] == k), "")

        def cmp(a, b):
            for (_, direction), x, y in zip(keys, a, b, strict=True):
                if x != y:
                    return direction if x > y else -direction
            return 0

        rows = sorted(
            ((d, [value(d, k) for k, _ in keys]) for d in self.docs),
            key=functools.cmp_to_key(lambda x, y: cmp(x[1], y[1])),
        )
        if body.get("search_after"):
            rows = [r for r in rows if cmp(r[1], body["search_after"]) > 0]
        include = body.get("source_includes")
        results = [
            {
                "doc_id": d["id"],
                "score": 1.0,
                "fields": [f for f in d["fields"] if include is None or f["name"] in include],
            }
            for d, _ in rows[: body["max_results"]]
        ]
        return {"results": results, "total_hits": len(self.docs)}

    def request(self, method: str, path: str, body: Any = None, headers: Any = None):
        return self._run(method, path, body)

    async def arequest(self, method: str, path: str, body: Any = None, headers: Any = None):
        await asyncio.sleep(0)
        return self._run(method, path, body)


class _AsyncAdapter:
    def __init__(self, backend: _PagedSearchBackend):
        self._backend = backend

    async def request(self, method: str, path: str, body: Any = None, headers: Any = None):
        return await self._backend.arequest(method, path, body, headers)


def test_sync_and_async_search_all_parity_and_validation():
    docs = [_native_doc(i, f"t{i % 7}") for i in range(135)]
    sync_backend = _PagedSearchBackend(docs)
    async_backend = _PagedSearchBackend(docs)

    sc = KoshaClient("http://kosha.test", api_key="k")
    sc._transport = sync_backend
    ac = AsyncKoshaClient("http://kosha.test", api_key="k")
    ac._transport = _AsyncAdapter(async_backend)

    body = {"query_text": "", "sort": [{"tag": {"order": "desc"}}], "source_includes": ["title"]}
    sync_ids = [h["doc_id"] for h in sc.namespace("docs").search_all(body, page_size=40)]

    async def collect():
        return [h["doc_id"] async for h in ac.namespace("docs").search_all(body, page_size=40)]

    async_ids = asyncio.run(collect())
    assert sync_ids == async_ids
    assert len(sync_ids) == 135
    assert sync_backend.calls == async_backend.calls
    assert body == {"query_text": "", "sort": [{"tag": {"order": "desc"}}], "source_includes": ["title"]}

    # Validation parity: invalid bodies fail before any HTTP I/O.
    for bad in (
        {"query_text": "", "from": 10},
        {"query_text": "", "search_after": ["x"]},
        {"query_text": "", "rerank": {"query": "x"}},
        {"query_text": "", "knn": {"field": "v", "vector": [1]}},
        {"query_text": "", "mode": "hybrid"},
    ):
        with pytest.raises(KoshaConfigError):
            ac.search_all("docs", bad)

    # Stuck cursor raises KoshaConfigError instead of looping.
    class StuckAsyncTransport:
        async def request(self, *a, **kw):
            return {"results": [{"doc_id": "same"}]}

    ac._transport = StuckAsyncTransport()

    async def run_stuck():
        return [h async for h in ac.search_all("docs", {"query_text": ""}, page_size=1)]

    with pytest.raises(KoshaConfigError):
        asyncio.run(run_stuck())


def test_sync_and_async_bulk_index_parity_and_async_iterable():
    class DualIndexTransport:
        def __init__(self, fail_id: str | None = None, slow_first: str | None = None):
            self.fail_id = fail_id
            self.slow_first = slow_first
            self.batches: list[list[tuple[str, str]]] = []

        def _handle(self, body: dict[str, Any]) -> dict[str, Any]:
            docs = body["documents"]
            self.batches.append([(d["id"], d["fields"][0]["value"]) for d in docs])
            if self.fail_id and any(d["id"] == self.fail_id for d in docs):
                raise KoshaRequestError(400, "bad", {"code": "invalid_argument", "retryable": False})
            return {"indexed_count": len(docs)}

        def request(self, method: str, path: str, body: Any = None, headers: Any = None):
            if self.slow_first and body["documents"][0]["id"] == self.slow_first:
                time.sleep(0.05)
            return self._handle(body)

        async def arequest(self, method: str, path: str, body: Any = None, headers: Any = None):
            if self.slow_first and body["documents"][0]["id"] == self.slow_first:
                await asyncio.sleep(0.05)
            return self._handle(body)

    class AsyncWrap:
        def __init__(self, inner: DualIndexTransport):
            self.inner = inner

        async def request(self, method: str, path: str, body: Any = None, headers: Any = None):
            return await self.inner.arequest(method, path, body, headers)

    # 1) Byte cap & grown repeated ID parity.
    one = len(json.dumps(_native_doc(1), separators=(",", ":")).encode()) + 1
    cap = 2 * one + 15
    docs_grow = [_native_doc(1), _native_doc(2), _native_doc(1, tag="grown")]

    st, at = DualIndexTransport(), DualIndexTransport()
    sc = KoshaClient("http://kosha.test", api_key="k")
    sc._transport = st
    ac = AsyncKoshaClient("http://kosha.test", api_key="k")
    ac._transport = AsyncWrap(at)

    sync_res = sc.namespace("n").bulk_index(docs_grow, max_bytes_per_batch=cap, concurrency=1)
    async_res = asyncio.run(
        ac.namespace("n").bulk_index(docs_grow, max_bytes_per_batch=cap, concurrency=1)
    )
    assert sync_res == async_res
    assert [[i for i, _ in b] for b in st.batches] == [[i for i, _ in b] for b in at.batches] == [
        ["d0002"],
        ["d0001"],
    ]

    # 2) Last-occurrence-wins ordering across in-flight batches + AsyncIterable input.
    def v(i: int, value: str) -> dict[str, Any]:
        return {"id": f"d{i:04d}", "fields": [{"name": "title", "field_type": "Text", "value": value}]}

    stream_docs = [v(0, "a"), v(1, "a"), v(2, "a"), v(0, "b"), v(3, "a"), v(3, "c")]

    async def doc_stream():
        for d in stream_docs:
            await asyncio.sleep(0)
            yield d

    at_ord = DualIndexTransport(slow_first="d0000")
    ac._transport = AsyncWrap(at_ord)
    out = asyncio.run(
        ac.namespace("n").bulk_index(doc_stream(), max_docs_per_batch=2, concurrency=4)
    )
    assert out["failures"] == []
    order = [x for b in at_ord.batches for x in b]
    assert order.index(("d0000", "b")) > order.index(("d0000", "a"))
    assert ("d0003", "c") in order and ("d0003", "a") not in order

    # 3) BulkError (on_error="stop") and on_error="continue" parity.
    docs_20 = [_native_doc(i) for i in range(20)]
    st_err, at_err = DualIndexTransport(fail_id="d0005"), DualIndexTransport(fail_id="d0005")
    sc._transport = st_err
    ac._transport = AsyncWrap(at_err)
    with pytest.raises(BulkError) as se:
        sc.bulk_index("n", docs_20, max_docs_per_batch=4, concurrency=1)
    with pytest.raises(BulkError) as ae:
        asyncio.run(ac.bulk_index("n", docs_20, max_docs_per_batch=4, concurrency=1))
    assert se.value.code == ae.value.code == "invalid_argument"
    assert se.value.result["indexed"] == ae.value.result["indexed"] == 4
    assert [f["ids"] for f in se.value.result["failures"]] == [
        f["ids"] for f in ae.value.result["failures"]
    ] == [["d0004", "d0005", "d0006", "d0007"]]

    ac._transport = AsyncWrap(DualIndexTransport(fail_id="d0005"))
    cont = asyncio.run(
        ac.bulk_index("n", docs_20, max_docs_per_batch=4, concurrency=2, on_error="continue")
    )
    assert cont["indexed"] == 16 and cont["batches"] == 5
    assert [f["batch_index"] for f in cont["failures"]] == [1]


def test_async_client_config_validation_and_env_resolution(monkeypatch):
    monkeypatch.setenv("KOSHA_HOST", "http://env.kosha.test:8080/")
    monkeypatch.setenv("KOSHA_API_KEY", "sk-from-env")

    c = AsyncKoshaClient(
        max_retries=5,
        base_delay_ms=1,
        max_delay_ms=2,
        max_retry_after_ms=5,
        total_budget_ms=10,
    )
    t = c._transport
    assert t.base_url == "http://env.kosha.test:8080"
    assert t.api_key == "sk-from-env"
    assert (t.max_retries, t.base_delay_ms, t.max_delay_ms, t.max_retry_after_ms, t.total_budget_ms) == (
        5, 1, 2, 5, 10
    )

    c_auth = AsyncKoshaClient(base_url="http://explicit.test", http_auth=("user", "sk-tuple"))
    assert c_auth._transport.base_url == "http://explicit.test"
    assert c_auth._transport.api_key == "sk-tuple"

    with pytest.raises(KoshaConfigError):
        AsyncKoshaClient("http://a.test", base_url="http://b.test")
    with pytest.raises(KoshaConfigError):
        AsyncKoshaClient("http://a.test", consistency="invalid")
    with pytest.raises(KoshaConfigError):
        AsyncKoshaClient("ftp://a.test")
    with pytest.raises(TypeError):
        AsyncKoshaClient("http://a.test", unknown_option=True)  # type: ignore[call-arg]


# ── 7. Bounded-concurrency agent retrieval example ────────────────────────────


def _load_example_module():
    path = os.path.join(
        os.path.dirname(__file__), "..", "examples", "async_agent_retrieval.py"
    )
    spec = importlib.util.spec_from_file_location("async_agent_retrieval", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_bounded_concurrency_agent_retrieval_example_enforces_bound():
    example = _load_example_module()

    async def run():
        async def handler(method, path, headers, body):
            await asyncio.sleep(0.08)
            req = json.loads(body.decode())
            q = req["query_text"]
            return 200, {}, {"results": [{"doc_id": f"hit-{q}"}], "total_hits": 1}, False

        srv = AsyncControllableServer(handler)
        await srv.start()
        try:
            queries = [f"clause-{i}" for i in range(9)]
            started = time.monotonic()
            async with AsyncKoshaClient(srv.url, api_key="sk-test") as client:
                ns = client.namespace("contracts")
                out = await example.retrieve_parallel(ns, queries, max_concurrency=3, max_results=2)
            elapsed = time.monotonic() - started

            assert set(out.keys()) == set(queries)
            for q in queries:
                assert out[q] == [{"doc_id": f"hit-{q}"}]
            assert 2 <= srv.peak_requests <= 3, f"expected bounded peak in [2, 3], got {srv.peak_requests}"
            # 9 x 80ms = 720ms serial; at concurrency=3 expect ~240ms (< 600ms).
            assert elapsed < 0.60, f"expected parallel bounded run <0.60s, took {elapsed:.3f}s"

            with pytest.raises(KoshaConfigError):
                async with AsyncKoshaClient(srv.url, api_key="sk-test") as client:
                    await example.retrieve_parallel(client.namespace("contracts"), queries, max_concurrency=0)
        finally:
            await srv.stop()

    asyncio.run(run())


def test_bounded_concurrency_example_cancels_sibling_tasks_on_cancel():
    example = _load_example_module()

    async def run():
        started = asyncio.Event()

        async def handler(method, path, headers, body):
            started.set()
            await asyncio.sleep(10.0)
            return 200, {}, {"results": []}, False

        srv = AsyncControllableServer(handler)
        await srv.start()
        try:
            async with AsyncKoshaClient(srv.url, api_key="sk-test") as client:
                ns = client.namespace("contracts")
                task = asyncio.create_task(
                    example.retrieve_parallel(ns, [f"q{i}" for i in range(6)], max_concurrency=2)
                )
                await asyncio.wait_for(started.wait(), timeout=2.0)
                await asyncio.sleep(0.03)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                assert client._transport.active_connections == 0
                assert len(srv.requests) <= 2
        finally:
            await srv.stop()

    asyncio.run(run())
