"""Asynchronous native Python client for Kosha (#595).

``AsyncKoshaClient`` and ``AsyncNamespace`` expose the native ``/v1`` contract
over nonblocking ``asyncio`` I/O with explicit lifecycle management
(``async with`` / ``await client.aclose()``) and cancellation propagation.
"""

from __future__ import annotations

import logging
import ssl
from collections.abc import AsyncIterable, Iterable, Sequence
from typing import Any

from . import native
from .async_transport import AsyncTransport
from .native import AsyncSearchIterator, KoshaConfigError, _apply_consistency, ns_path, validate_namespace_name
from .transport import (
    _POOL_MAXSIZE,
    DEFAULT_BASE_DELAY_MS,
    DEFAULT_MAX_DELAY_MS,
    DEFAULT_MAX_RETRY_AFTER_MS,
    DEFAULT_TOTAL_BUDGET_MS,
    resolve_connection_config,
)

logger = logging.getLogger(__name__)


class AsyncNamespace:
    """Immutable async handle on one Kosha namespace for the native ``/v1`` API."""

    __slots__ = ("_transport", "_name", "_consistency")

    def __init__(
        self, transport: Any, name: str, *, consistency: str | None = None
    ) -> None:
        self._transport = transport
        self._name = validate_namespace_name(name)
        self._consistency = consistency

    @property
    def name(self) -> str:
        return self._name

    async def _call(
        self,
        method: str,
        action: str | None = None,
        body: Any = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        path = ns_path(self._name, action)
        if headers is not None:
            return await self._transport.request(method, path, body, headers=headers)
        return await self._transport.request(method, path, body)

    async def put_schema(
        self, schema: dict, *, headers: dict[str, str] | None = None
    ) -> dict:
        return await self._call("POST", "schema", schema, headers=headers)

    async def get_schema(self, *, headers: dict[str, str] | None = None) -> dict:
        return await self._call("GET", "schema", headers=headers)

    async def set_shards(
        self, shards: int, *, headers: dict[str, str] | None = None
    ) -> dict:
        """Configure the shard count (1..=256) before the first write."""
        return await self._call(
            "POST", "shards", {"shards": native.validate_shard_count(shards)}, headers=headers
        )

    async def upsert(
        self,
        documents: Sequence[dict],
        *,
        condition: dict | None = None,
        headers: dict[str, str] | None = None,
    ) -> dict:
        body: dict = {"documents": list(documents)}
        if condition is not None:
            body["condition"] = dict(condition)
        return await self._call("POST", "documents", body, headers=headers)

    async def merge(
        self,
        documents: Sequence[dict],
        *,
        condition: dict | None = None,
        headers: dict[str, str] | None = None,
    ) -> dict:
        body: dict = {"documents": list(documents)}
        if condition is not None:
            body["condition"] = dict(condition)
        return await self._call("POST", "replace", body, headers=headers)

    async def search(
        self, body: dict, *, headers: dict[str, str] | None = None
    ) -> dict:
        return await self._call(
            "POST", "search", _apply_consistency(body, self._consistency), headers=headers
        )

    def search_all(
        self, body: dict, page_size: int | None = None
    ) -> AsyncSearchIterator:
        return native.async_search_all(
            self._transport,
            self._name,
            _apply_consistency(body, self._consistency),
            page_size=page_size,
        )

    async def bulk_index(
        self,
        documents: Iterable[dict] | AsyncIterable[dict],
        max_docs_per_batch: int = 500,
        max_bytes_per_batch: int = 8 * 1024 * 1024,
        concurrency: int = 2,
        on_error: str = "stop",
    ) -> dict:
        return await native.async_bulk_index(
            self._transport,
            self._name,
            documents,
            max_docs_per_batch=max_docs_per_batch,
            max_bytes_per_batch=max_bytes_per_batch,
            concurrency=concurrency,
            on_error=on_error,
        )

    async def exists(
        self, ids: Sequence[str], *, headers: dict[str, str] | None = None
    ) -> dict:
        return await self._call("POST", "exists", {"ids": list(ids)}, headers=headers)

    async def delete_by_query(
        self, body: dict, *, headers: dict[str, str] | None = None
    ) -> dict:
        return await self._call("POST", "delete", body, headers=headers)

    async def read(
        self, body: dict, *, headers: dict[str, str] | None = None
    ) -> dict:
        return await self._call("POST", "read", body, headers=headers)

    async def flush(self, *, headers: dict[str, str] | None = None) -> dict:
        return await self._call("POST", "flush", {}, headers=headers)

    async def stats(self, *, headers: dict[str, str] | None = None) -> dict:
        return await self._call("GET", "stats", headers=headers)

    async def branch(
        self, name: str, *, headers: dict[str, str] | None = None
    ) -> dict:
        return await self._call("POST", "branch", {"name": name}, headers=headers)

    async def list_branches(self, *, headers: dict[str, str] | None = None) -> dict:
        return await self._call("GET", "branches", headers=headers)


class AsyncKoshaClient:
    """Asynchronous Kosha ``/v1`` client with cancellation and lifecycle cleanup.

    Use as an async context manager to guarantee connection cleanup::

        async with AsyncKoshaClient("http://localhost:8080", api_key="sk-...") as client:
            ns = client.namespace("docs")
            hits = await ns.search({"query_text": "indemnity", "max_results": 5})

    Or manage cleanup explicitly with ``await client.aclose()``.
    """

    def __init__(
        self,
        hosts: Any = None,
        *,
        base_url: str | None = None,
        http_auth: Any = None,
        api_key: str | None = None,
        timeout: float = 60,
        max_retries: int = 3,
        retry_on_timeout: bool = True,
        retry_budget: float | None = None,
        consistency: str | None = None,
        retry_non_idempotent: bool = False,
        base_delay_ms: float = DEFAULT_BASE_DELAY_MS,
        max_delay_ms: float = DEFAULT_MAX_DELAY_MS,
        max_retry_after_ms: float = DEFAULT_MAX_RETRY_AFTER_MS,
        total_budget_ms: float = DEFAULT_TOTAL_BUDGET_MS,
        headers: dict[str, str] | None = None,
        max_connections: int = _POOL_MAXSIZE,
        ssl_context: ssl.SSLContext | None = None,
    ) -> None:
        if consistency is not None and consistency not in ("strong", "eventual"):
            raise KoshaConfigError("consistency must be 'strong', 'eventual' or None")
        try:
            kosha_url, resolved_api_key = resolve_connection_config(
                hosts,
                base_url=base_url,
                http_auth=http_auth,
                api_key=api_key,
            )
        except ValueError as e:
            raise KoshaConfigError(str(e)) from e

        self._transport: Any = AsyncTransport(
            base_url=kosha_url,
            api_key=resolved_api_key,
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
            max_connections=max_connections,
            ssl_context=ssl_context,
        )
        self._kosha_url = kosha_url
        self._consistency = consistency
        self._timeout = timeout
        logger.info(
            "AsyncKoshaClient targeting %s api_key=%s",
            kosha_url,
            bool(resolved_api_key),
        )

    @property
    def is_closed(self) -> bool:
        return bool(getattr(self._transport, "is_closed", False))

    async def __aenter__(self) -> AsyncKoshaClient:
        if self.is_closed:
            raise RuntimeError("AsyncKoshaClient is closed")
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Close the underlying transport and release all pooled connections."""
        if hasattr(self._transport, "aclose"):
            await self._transport.aclose()

    def namespace(self, name: str) -> AsyncNamespace:
        """Return an immutable async handle on namespace ``name``. Sends nothing."""
        return AsyncNamespace(self._transport, name, consistency=self._consistency)

    async def create_namespace(
        self,
        name: str,
        schema: dict | None = None,
        *,
        headers: dict[str, str] | None = None,
    ) -> dict:
        validate_namespace_name(name)
        body: dict[str, Any] = {"namespace": name}
        if schema is not None:
            body["schema"] = schema
        if headers is not None:
            return await self._transport.request("POST", "v1/namespaces", body, headers=headers)
        return await self._transport.request("POST", "v1/namespaces", body)

    async def set_shards(
        self,
        namespace: str,
        shards: int,
        *,
        headers: dict[str, str] | None = None,
    ) -> dict:
        """Set the shard count (1..=256) on an empty namespace before its first write."""
        validate_namespace_name(namespace)
        count = native.validate_shard_count(shards)
        path = ns_path(namespace, "shards")
        if headers is not None:
            return await self._transport.request("POST", path, {"shards": count}, headers=headers)
        return await self._transport.request("POST", path, {"shards": count})

    async def list_namespaces(self, *, headers: dict[str, str] | None = None) -> dict:
        if headers is not None:
            return await self._transport.request("GET", "v1/namespaces", headers=headers)
        return await self._transport.request("GET", "v1/namespaces")

    async def delete_namespace(
        self, name: str, *, headers: dict[str, str] | None = None
    ) -> dict:
        validate_namespace_name(name)
        path = ns_path(name)
        if headers is not None:
            return await self._transport.request("DELETE", path, headers=headers)
        return await self._transport.request("DELETE", path)

    async def ping(self) -> bool:
        """Check whether Kosha is reachable (``GET /v1/healthz``).

        Task cancellation (``asyncio.CancelledError``) propagates unchanged.
        """
        try:
            await self._transport.request("GET", "v1/healthz")
            return True
        except Exception:  # noqa: BLE001 - matches KoshaClient.ping()
            return False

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
        """Send a low-level request through the shared retry and error pipeline."""
        kwargs: dict[str, Any] = {}
        if timeout is not None:
            kwargs["timeout"] = timeout
        if max_retries is not None:
            kwargs["max_retries"] = max_retries
        if retry_non_idempotent is not None:
            kwargs["retry_non_idempotent"] = retry_non_idempotent
        if headers is not None:
            kwargs["headers"] = headers
        return await self._transport.request(method, path, body, **kwargs)

    def search_all(
        self, namespace: str, body: dict, page_size: int | None = None
    ) -> AsyncSearchIterator:
        """Yield every hit of a native ``/v1`` search body asynchronously."""
        return native.async_search_all(
            self._transport,
            namespace,
            _apply_consistency(body, self._consistency),
            page_size=page_size,
        )

    async def bulk_index(
        self,
        namespace: str,
        documents: Iterable[dict] | AsyncIterable[dict],
        max_docs_per_batch: int = 500,
        max_bytes_per_batch: int = 8 * 1024 * 1024,
        concurrency: int = 2,
        on_error: str = "stop",
    ) -> dict:
        """Upsert native documents asynchronously in bounded-concurrency batches."""
        return await native.async_bulk_index(
            self._transport,
            namespace,
            documents,
            max_docs_per_batch=max_docs_per_batch,
            max_bytes_per_batch=max_bytes_per_batch,
            concurrency=concurrency,
            on_error=on_error,
        )
