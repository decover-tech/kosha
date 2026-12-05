"""Nonblocking asyncio HTTP/1.1 transport for AsyncKoshaClient (#595).

Shares JSON serialization, error mapping, idempotency classification and
retry policy (``clients/conformance/RETRY.md``) with the synchronous
``Transport`` in ``transport.py``, while using pure stdlib ``asyncio``
nonblocking I/O, client-scoped keep-alive pooling, explicit ``aclose()``
connection cleanup and immediate cancellation propagation.
"""

from __future__ import annotations

import asyncio
import collections
import http.client
import io
import logging
import ssl
import sys
import time
import urllib.request
from typing import Any
from urllib.parse import urlsplit

from .native import KoshaConfigError
from .transport import (
    _POOL_IDLE_SECS,
    _POOL_MAX_AGE_SECS,
    _POOL_MAXSIZE,
    DEFAULT_BASE_DELAY_MS,
    DEFAULT_MAX_DELAY_MS,
    DEFAULT_MAX_RETRY_AFTER_MS,
    DEFAULT_TOTAL_BUDGET_MS,
    KoshaRequestError,
    _BaseTransport,
    _is_read,
    build_request_headers,
    build_request_url,
    decode_response_or_error,
    encode_json,
    is_idempotent,
)

logger = logging.getLogger(__name__)

_ASYNC_USER_AGENT = f"kosha-python-async/{sys.version_info[0]}.{sys.version_info[1]}"
_MAX_HEADER_LINES = 256
_MAX_HEADER_BYTES = 128 * 1024
# On Python 3.10, asyncio.TimeoutError is distinct from builtin TimeoutError.
_TIMEOUT_ERRORS: tuple[type[BaseException], ...] = (
    (TimeoutError,)
    if asyncio.TimeoutError is TimeoutError
    else (asyncio.TimeoutError, TimeoutError)
)
_TRANSPORT_ERRORS: tuple[type[BaseException], ...] = (
    *_TIMEOUT_ERRORS,
    OSError,
    asyncio.IncompleteReadError,
    http.client.HTTPException,
)


class _AsyncConnection:
    """One keep-alive asyncio HTTP/1.1 connection."""

    __slots__ = ("reader", "writer", "opened", "last_used", "closed")

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        now = time.monotonic()
        self.reader = reader
        self.writer = writer
        self.opened = now
        self.last_used = now
        self.closed = False

    def is_usable(self, idle_secs: float, max_age_secs: float) -> bool:
        if self.closed or self.writer.is_closing() or self.reader.at_eof():
            return False
        now = time.monotonic()
        if now - self.last_used > idle_secs or now - self.opened > max_age_secs:
            return False
        # Unread buffered bytes on an idle connection cannot carry a new request.
        if getattr(self.reader, "_buffer", b""):
            return False
        return True

    def close_nowait(self, *, abort: bool = False) -> None:
        """Close or abort the underlying transport synchronously (safe on cancellation)."""
        if self.closed:
            return
        self.closed = True
        try:
            transport = self.writer.transport
            if abort and transport is not None:
                transport.abort()
            else:
                self.writer.close()
        except Exception:  # noqa: BLE001 - best-effort socket teardown
            pass

    async def aclose(self, *, abort: bool = False) -> None:
        """Close the connection and await transport teardown."""
        self.close_nowait(abort=abort)
        try:
            await asyncio.wait_for(self.writer.wait_closed(), timeout=1.0)
        except (*_TIMEOUT_ERRORS, OSError, RuntimeError):
            pass


def _host_header(host: str, port: int, scheme: str) -> str:
    host_part = f"[{host}]" if ":" in host else host
    default_port = 443 if scheme == "https" else 80
    return host_part if port == default_port else f"{host_part}:{port}"


def _proxy_url_for(url: str) -> str | None:
    """Return the configured proxy URL for ``url``, or ``None`` if direct."""
    parts = urlsplit(url)
    host = parts.hostname or ""
    if urllib.request.proxy_bypass(host):
        return None
    proxy = urllib.request.getproxies().get(parts.scheme)
    if not proxy:
        return None
    if "://" not in proxy:
        proxy = f"http://{proxy}"
    return proxy


async def _read_headers(reader: asyncio.StreamReader) -> http.client.HTTPMessage:
    raw = bytearray()
    lines = 0
    while True:
        line = await reader.readline()
        if not line:
            raise http.client.RemoteDisconnected(
                "Remote end closed connection while reading headers"
            )
        if line in (b"\r\n", b"\n"):
            break
        lines += 1
        raw.extend(line)
        if lines > _MAX_HEADER_LINES or len(raw) > _MAX_HEADER_BYTES:
            raise http.client.HTTPException("HTTP response headers exceeded limit")
    return http.client.parse_headers(io.BytesIO(bytes(raw)))


async def _read_chunked_body(reader: asyncio.StreamReader) -> bytes:
    buf = bytearray()
    while True:
        size_line = await reader.readline()
        if not size_line:
            raise http.client.IncompleteRead(bytes(buf))
        size_token = size_line.split(b";", 1)[0].strip()
        try:
            chunk_size = int(size_token, 16)
        except ValueError as e:
            raise http.client.HTTPException(f"invalid chunk size {size_token!r}") from e
        if chunk_size < 0:
            raise http.client.HTTPException(f"negative chunk size {chunk_size}")
        if chunk_size == 0:
            # Consume optional trailer headers until the terminating empty line.
            while True:
                trailer = await reader.readline()
                if not trailer or trailer in (b"\r\n", b"\n"):
                    break
            return bytes(buf)
        chunk = await reader.readexactly(chunk_size)
        buf.extend(chunk)
        crlf = await reader.readexactly(2)
        if crlf != b"\r\n":
            raise http.client.HTTPException("malformed chunk terminator")


async def _read_response(
    reader: asyncio.StreamReader, method: str
) -> tuple[int, str, http.client.HTTPMessage, bytes, bool]:
    """Read one HTTP/1.x response from ``reader``."""
    while True:
        status_line = await reader.readline()
        if not status_line:
            raise http.client.RemoteDisconnected(
                "Remote end closed connection without response"
            )
        decoded = status_line.decode("latin-1").rstrip("\r\n")
        parts = decoded.split(" ", 2)
        if len(parts) < 2 or not parts[0].startswith("HTTP/"):
            raise http.client.BadStatusLine(decoded)
        version = parts[0].upper()
        try:
            status = int(parts[1])
        except ValueError as e:
            raise http.client.BadStatusLine(decoded) from e
        reason = parts[2] if len(parts) > 2 else ""
        resp_headers = await _read_headers(reader)
        # Skip 1xx interim responses (e.g. 100 Continue) except 101 Switching Protocols.
        if 100 <= status < 200 and status != 101:
            continue
        break

    conn_values = ",".join(resp_headers.get_all("Connection") or ()).lower()
    conn_tokens = {token.strip() for token in conn_values.split(",") if token.strip()}
    if version == "HTTP/1.0":
        will_close = "keep-alive" not in conn_tokens
    else:
        will_close = "close" in conn_tokens

    te = (resp_headers.get("Transfer-Encoding") or "").lower()
    cl = resp_headers.get("Content-Length")

    if (
        method.upper() == "HEAD"
        or status in (204, 304)
        or (100 <= status < 200)
        or (method.upper() == "CONNECT" and 200 <= status < 300)
    ):
        body = b""
    elif "chunked" in te:
        body = await _read_chunked_body(reader)
    elif cl is not None:
        try:
            length = int(cl.strip())
        except ValueError as e:
            raise http.client.HTTPException(f"invalid Content-Length {cl!r}") from e
        if length < 0:
            raise http.client.HTTPException(f"negative Content-Length {length}")
        body = await reader.readexactly(length) if length > 0 else b""
    else:
        body = await reader.read()
        will_close = True

    return status, reason, resp_headers, body, will_close


def _encode_http_request(
    method: str,
    target: str,
    host_hdr: str,
    headers: dict[str, str],
    data: bytes | None,
) -> bytes:
    lines = [f"{method.upper()} {target} HTTP/1.1"]
    seen: set[str] = set()
    ordered: list[tuple[str, str]] = [
        ("Host", host_hdr),
        ("User-Agent", _ASYNC_USER_AGENT),
    ]
    for name, value in headers.items():
        ordered.append((name, str(value)))

    # Keep the last value for case-insensitive duplicate header names so caller
    # overrides replace defaults cleanly.
    deduped: list[tuple[str, str]] = []
    for name, value in reversed(ordered):
        low = name.lower()
        if low in seen:
            continue
        seen.add(low)
        deduped.append((name, value))
    deduped.reverse()

    if data is not None:
        if "content-length" not in seen:
            deduped.append(("Content-Length", str(len(data))))
    elif method.upper() in ("POST", "PUT", "PATCH") and "content-length" not in seen:
        deduped.append(("Content-Length", "0"))

    for name, value in deduped:
        lines.append(f"{name}: {value}")
    head = ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1")
    return head + data if data is not None else head


class _AsyncPool:
    """Client-scoped keep-alive pool keyed by ``(scheme, host, port)``."""

    def __init__(
        self,
        *,
        max_connections: int = _POOL_MAXSIZE,
        idle_secs: float = _POOL_IDLE_SECS,
        max_age_secs: float = _POOL_MAX_AGE_SECS,
    ) -> None:
        self.max_connections = max(1, int(max_connections))
        self.idle_secs = idle_secs
        self.max_age_secs = max_age_secs
        self._idle: dict[tuple[str, str, int], collections.deque[_AsyncConnection]] = {}
        self._active: set[_AsyncConnection] = set()
        self._closed = False

    @property
    def idle_count(self) -> int:
        return sum(len(q) for q in self._idle.values())

    @property
    def active_count(self) -> int:
        return len(self._active)

    def acquire_idle(self, key: tuple[str, str, int]) -> _AsyncConnection | None:
        if self._closed:
            return None
        queue = self._idle.get(key)
        if not queue:
            return None
        while queue:
            conn = queue.pop()
            if conn.is_usable(self.idle_secs, self.max_age_secs):
                self._active.add(conn)
                return conn
            conn.close_nowait()
        self._idle.pop(key, None)
        return None

    def track_active(self, conn: _AsyncConnection) -> None:
        self._active.add(conn)

    def discard_active(self, conn: _AsyncConnection, *, abort: bool = False) -> None:
        self._active.discard(conn)
        conn.close_nowait(abort=abort)

    def release(self, key: tuple[str, str, int], conn: _AsyncConnection, *, keep_alive: bool) -> None:
        self._active.discard(conn)
        if self._closed or not keep_alive:
            conn.close_nowait()
            return
        now = time.monotonic()
        if conn.closed or conn.writer.is_closing() or now - conn.opened > self.max_age_secs:
            conn.close_nowait()
            return
        conn.last_used = now
        queue = self._idle.setdefault(key, collections.deque())
        queue.append(conn)
        while len(queue) > self.max_connections:
            oldest = queue.popleft()
            oldest.close_nowait()

    def clear_idle(self, key: tuple[str, str, int]) -> None:
        queue = self._idle.pop(key, None)
        if not queue:
            return
        while queue:
            queue.popleft().close_nowait()

    async def aclose(self) -> None:
        self._closed = True
        idle_conns: list[_AsyncConnection] = []
        for queue in self._idle.values():
            idle_conns.extend(queue)
        self._idle.clear()
        active_conns = list(self._active)
        self._active.clear()
        for conn in active_conns:
            conn.close_nowait(abort=True)
        for conn in idle_conns:
            conn.close_nowait(abort=False)
        all_conns = idle_conns + active_conns
        if all_conns:
            await asyncio.gather(
                *(conn.aclose() for conn in all_conns), return_exceptions=True
            )


class AsyncTransport(_BaseTransport):
    """Nonblocking asyncio HTTP/1.1 transport for Kosha API requests.

    Implements the exact retry, error and serialization contract of
    ``Transport`` (``clients/conformance/RETRY.md``) without blocking the
    event loop:

    * Connections are kept alive per client instance and released by
      ``await transport.aclose()`` (or exiting ``async with``).
    * Cancelling the calling task (``asyncio.CancelledError``) immediately
      aborts any in-flight socket, interrupts backoff sleeps, prevents later
      retries, and re-raises ``CancelledError``.
    """

    def __init__(
        self,
        base_url: str,
        api_key: str | None = None,
        timeout: float = 60,
        max_retries: int = 3,
        retry_on_timeout: bool = True,
        retry_non_idempotent: bool = False,
        base_delay_ms: float = DEFAULT_BASE_DELAY_MS,
        max_delay_ms: float = DEFAULT_MAX_DELAY_MS,
        max_retry_after_ms: float = DEFAULT_MAX_RETRY_AFTER_MS,
        total_budget_ms: float = DEFAULT_TOTAL_BUDGET_MS,
        headers: dict[str, str] | None = None,
        retry_budget: float | None = None,
        max_connections: int = _POOL_MAXSIZE,
        ssl_context: ssl.SSLContext | None = None,
    ) -> None:
        parts = urlsplit(base_url.rstrip("/"))
        if parts.scheme.lower() not in ("http", "https") or not parts.hostname:
            raise KoshaConfigError(f"invalid Kosha base_url: {base_url!r}")
        super().__init__(
            base_url=base_url,
            api_key=api_key,
            timeout=timeout,
            max_retries=max_retries,
            retry_on_timeout=retry_on_timeout,
            retry_non_idempotent=retry_non_idempotent,
            base_delay_ms=base_delay_ms,
            max_delay_ms=max_delay_ms,
            max_retry_after_ms=max_retry_after_ms,
            total_budget_ms=total_budget_ms,
            headers=headers,
            retry_budget=retry_budget,
        )
        self._ssl_context = ssl_context
        self._pool = _AsyncPool(max_connections=max_connections)
        self._closed = False

    @property
    def is_closed(self) -> bool:
        return self._closed

    @property
    def idle_connections(self) -> int:
        return self._pool.idle_count

    @property
    def active_connections(self) -> int:
        return self._pool.active_count

    async def __aenter__(self) -> AsyncTransport:
        if self._closed:
            raise RuntimeError("AsyncTransport is closed")
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Close all idle and in-flight connections owned by this transport."""
        if self._closed:
            return
        self._closed = True
        await self._pool.aclose()

    async def _open_connection(
        self,
        scheme: str,
        host: str,
        port: int,
        proxy_url: str | None,
    ) -> _AsyncConnection:
        if proxy_url is not None:
            proxy = urlsplit(proxy_url)
            proxy_host = proxy.hostname or ""
            proxy_port = proxy.port or (443 if proxy.scheme == "https" else 80)
            reader, writer = await asyncio.open_connection(proxy_host, proxy_port)
            conn = _AsyncConnection(reader, writer)
            if scheme == "https":
                try:
                    authority = _host_header(host, port, "http")
                    connect_req = (
                        f"CONNECT {authority} HTTP/1.1\r\n"
                        f"Host: {authority}\r\n\r\n"
                    ).encode("latin-1")
                    writer.write(connect_req)
                    await writer.drain()
                    status, reason, _, _, _ = await _read_response(reader, "CONNECT")
                    if status != 200:
                        raise OSError(f"proxy CONNECT failed: {status} {reason}")
                    loop = asyncio.get_running_loop()
                    ssl_ctx = self._ssl_context or ssl.create_default_context()
                    new_transport = await loop.start_tls(
                        writer.transport,
                        writer.transport.get_protocol(),
                        ssl_ctx,
                        server_hostname=host,
                    )
                    writer._transport = new_transport  # type: ignore[attr-defined]
                except BaseException:
                    conn.close_nowait(abort=True)
                    raise
            return conn

        ssl_arg: ssl.SSLContext | None = None
        if scheme == "https":
            ssl_arg = self._ssl_context or ssl.create_default_context()
        reader, writer = await asyncio.open_connection(host, port, ssl=ssl_arg)
        return _AsyncConnection(reader, writer)

    async def _exchange_once(
        self,
        method: str,
        url: str,
        data: bytes | None,
        headers: dict[str, str],
        state: dict[str, Any],
    ) -> tuple[int, str, http.client.HTTPMessage, bytes]:
        parts = urlsplit(url)
        scheme = parts.scheme.lower()
        host = parts.hostname or ""
        port = parts.port or (443 if scheme == "https" else 80)
        proxy_url = _proxy_url_for(url)
        use_pool = proxy_url is None
        pool_key = (scheme, host, port)

        if proxy_url is not None and scheme == "http":
            target = url
        else:
            target = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")

        host_hdr = _host_header(host, port, scheme)
        wire_request = _encode_http_request(method, target, host_hdr, headers, data)

        conn: _AsyncConnection | None = None
        reused = False
        if use_pool:
            conn = self._pool.acquire_idle(pool_key)
            reused = conn is not None

        state["reused"] = reused
        state["sent"] = False

        if conn is None:
            conn = await self._open_connection(scheme, host, port, proxy_url)
            if self._closed:
                conn.close_nowait()
                raise RuntimeError("AsyncTransport is closed")
            self._pool.track_active(conn)

        state["conn"] = conn
        try:
            # Mark sent immediately before queuing bytes onto the socket so a
            # timeout during drain/response is treated as post-write under RETRY.md.
            state["sent"] = True
            conn.writer.write(wire_request)
            await conn.writer.drain()
            status, reason, resp_headers, body, will_close = await _read_response(
                conn.reader, method
            )
        except BaseException:
            # Never return an interrupted or half-read socket to the pool.
            self._pool.discard_active(conn, abort=True)
            state["conn"] = None
            raise

        self._pool.release(pool_key, conn, keep_alive=use_pool and not will_close)
        state["conn"] = None
        return status, reason, resp_headers, body

    async def _send(
        self,
        method: str,
        path: str,
        url: str,
        data: bytes | None,
        headers: dict[str, str],
        attempt_timeout: float,
    ) -> tuple[int, str, http.client.HTTPMessage, bytes, bool]:
        """Run one attempt with stale-connection read resend, returning
        ``(status, reason, headers, body, before_write)`` on success or raising
        with ``_kosha_before_write`` attached on transport error.
        """
        parts = urlsplit(url)
        pool_key = (
            parts.scheme.lower(),
            parts.hostname or "",
            parts.port or (443 if parts.scheme.lower() == "https" else 80),
        )
        resend_stale = _is_read(method, path)

        while True:
            state: dict[str, Any] = {"sent": False, "reused": False, "conn": None}
            try:
                status, reason, resp_headers, body = await asyncio.wait_for(
                    self._exchange_once(method, url, data, headers, state),
                    timeout=attempt_timeout,
                )
                return status, reason, resp_headers, body, False
            except _TRANSPORT_ERRORS as e:
                conn = state.get("conn")
                if conn is not None:
                    self._pool.discard_active(conn, abort=True)
                is_timeout = isinstance(e, _TIMEOUT_ERRORS)
                stale = bool(state.get("reused")) and not is_timeout
                if stale:
                    self._pool.clear_idle(pool_key)
                    if resend_stale and not self._closed:
                        resend_stale = False
                        continue
                before_write = (not state.get("sent")) or stale
                e._kosha_before_write = before_write  # type: ignore[attr-defined]
                raise

    async def request(
        self,
        method: str,
        path: str,
        body: Any = None,
        headers: dict[str, str] | None = None,
        *,
        timeout: float | None = None,
        max_retries: int | None = None,
        retry_non_idempotent: bool | None = None,
    ) -> Any:
        """Send an async HTTP request and return the parsed JSON response."""
        if self._closed:
            raise RuntimeError("AsyncTransport is closed")

        url = build_request_url(self.base_url, path)
        # Serialized once, so every attempt replays identical bytes.
        data = encode_json(body) if body is not None else None
        idempotent = is_idempotent(method, "/" + path.lstrip("/"))
        attempts = max(1, int(self.max_retries if max_retries is None else max_retries))
        attempt_timeout = self.timeout if timeout is None else timeout
        rni = (
            self.retry_non_idempotent
            if retry_non_idempotent is None
            else retry_non_idempotent
        )
        started = time.monotonic()
        req_headers = build_request_headers(self.api_key, self.headers, headers)

        attempt = 0
        while True:
            if self._closed:
                raise RuntimeError("AsyncTransport is closed")
            attempt += 1
            delay: float | None = None
            cause: Exception | None = None
            try:
                status, reason, resp_headers, body_bytes, _ = await self._send(
                    method, path, url, data, req_headers, attempt_timeout
                )
            except _TRANSPORT_ERRORS as e:
                if self._closed:
                    raise RuntimeError("AsyncTransport is closed") from e
                before_write = bool(getattr(e, "_kosha_before_write", False))
                retry = self._should_retry_transport_error(
                    e,
                    idempotent=idempotent,
                    before_write=before_write,
                    retry_non_idempotent=rni,
                )
                detail = "timed out" if isinstance(e, _TIMEOUT_ERRORS) else e
                error = KoshaRequestError(0, f"{method} {path} failed: {detail}")
                cause = e
            else:
                parsed, error, retry, delay = decode_response_or_error(
                    status,
                    reason,
                    resp_headers,
                    body_bytes,
                    idempotent=idempotent,
                    retry_non_idempotent=rni,
                )
                if error is None:
                    return parsed

            error.attempts = attempt
            sleep_ms = self._next_retry_delay_ms(
                retry=retry,
                attempt=attempt,
                attempts=attempts,
                delay=delay,
                started=started,
            )
            if sleep_ms is None:
                # A 4xx is the caller's to handle; see Transport.request.
                level = logging.DEBUG if 400 <= error.status_code < 500 else logging.WARNING
                logger.log(
                    level,
                    "Kosha async request failed: %s %s → %s %s (attempts=%d)",
                    method, path, error.status_code, error.info or error.error, attempt,
                )
                raise error from cause
            logger.info(
                "Kosha async request %s %s: retrying in %.0f ms (attempt %d of %d)",
                method, path, sleep_ms, attempt, attempts,
            )
            # Cancellation during backoff sleep immediately raises CancelledError
            # and prevents any subsequent retry attempt from being dispatched.
            await asyncio.sleep(sleep_ms / 1000.0)

    async def request_with_ns(
        self,
        method: str,
        path_template: str,
        namespace: str,
        body: Any = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        """Convenience: substitute ``{namespace}`` and send an async request."""
        path = path_template.replace("{namespace}", namespace)
        return await self.request(method, path, body, headers=headers)
