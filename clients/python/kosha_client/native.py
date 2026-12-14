"""Native /v1 helpers shared with the TypeScript and Go SDKs (#351).

``search_all`` pages a search with ``search_after``; ``bulk_index`` indexes
many documents in batches with bounded concurrency. Both take Kosha-native
bodies (``{"query_text": ..., "filter": ...}``, ``{"id": ..., "fields":
[...]}``), not OpenSearch DSL, and behave exactly like ``searchAll`` /
``bulkIndex`` in the other SDKs (clients/conformance pins all three).
"""

from __future__ import annotations

import asyncio
import collections
import json
import os
import threading
import urllib.parse
import warnings
from collections.abc import AsyncIterable, AsyncIterator, Iterable, Iterator, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from typing import Any

from .transport import KoshaRequestError, encode_json

DEFAULT_PAGE_SIZE = 500
_ID_ASC = {"_id": {"order": "asc"}}


class KoshaCompatibilityWarning(UserWarning):
    """A compatibility (OpenSearch) call asked for something Kosha does not do.

    Raised as ``KoshaConfigError`` instead when ``KOSHA_COMPAT_STRICT=1``;
    strict will become the default in a future major release (SDK.md).
    """


def compat_unsupported(message: str) -> None:
    """Report an unsupported compatibility request: warn, or raise in strict mode."""
    if os.environ.get("KOSHA_COMPAT_STRICT", "").lower() in ("1", "true", "yes"):
        raise KoshaConfigError(message + " (KOSHA_COMPAT_STRICT is set)")
    warnings.warn(message, KoshaCompatibilityWarning, stacklevel=3)


class KoshaConfigError(ValueError):
    """Bad arguments for a helper; nothing was sent."""


class BulkError(KoshaRequestError):
    """A ``bulk_index`` that stopped on a failed batch.

    ``result`` is what was done: ``{"indexed", "batches", "failures"}``.
    """

    def __init__(self, result: dict):
        first = result["failures"][0]
        cause = first["error"]
        info = getattr(cause, "info", None) or {}
        super().__init__(
            getattr(cause, "status_code", 0),
            f"bulk index stopped: batch {first['batch_index']} failed: {cause}",
            info,
        )
        self.attempts = getattr(cause, "attempts", 1)
        self.result = result


def ns_path(namespace: str, action: str | None = None) -> str:
    path = "v1/namespaces/" + urllib.parse.quote(str(namespace), safe="")
    return f"{path}/{action}" if action else path


def validate_shard_count(shards: Any) -> int:
    if isinstance(shards, bool) or not isinstance(shards, int) or shards < 1 or shards > 256:
        raise KoshaConfigError(f"shards must be an integer between 1 and 256, got {shards!r}")
    return shards


def _sort_key(entry: Any) -> str:
    if isinstance(entry, str):
        return entry
    if isinstance(entry, dict) and len(entry) == 1:
        return next(iter(entry))
    raise KoshaConfigError(f"search_all: unsupported sort entry {entry!r}")


def _is_descending(entry: dict, key: str) -> bool:
    spec = entry.get(key)
    return isinstance(spec, dict) and spec.get("order") == "desc"


def paged_request(body: dict, page_size: int) -> tuple[dict, list[str], list[bool]]:
    """The body search_all sends for each page, its sort keys, and whether
    each key sorts descending.

    Sort fields are kept in ``source_includes`` and taken out of
    ``source_excludes``: the cursor is read from them.
    """
    if "from" in body:
        raise KoshaConfigError("search_all pages with search_after; do not set from")
    if "search_after" in body:
        raise KoshaConfigError("search_all sets search_after itself")
    if "rerank" in body:
        raise KoshaConfigError("search_all cannot page a reranked search")
    if "knn" in body or "rank" in body or body.get("mode") in ("semantic", "hybrid"):
        raise KoshaConfigError("search_all cannot page a kNN or hybrid search")
    if not isinstance(page_size, int) or page_size < 1:
        raise KoshaConfigError("page_size must be a positive integer")
    sort = [{e: {"order": "asc"}} if isinstance(e, str) else dict(e) for e in body.get("sort") or []]
    keys = [_sort_key(e) for e in sort]
    descending = [_is_descending(e, k) for e, k in zip(sort, keys)]
    if not keys or keys[-1] != "_id":
        sort.append(dict(_ID_ASC))
        keys.append("_id")
        descending.append(False)
    out = {**body, "sort": sort, "max_results": page_size}
    if body.get("source_includes") is not None:
        include = list(body["source_includes"])
        for k in keys:
            if k not in ("_id", "_score") and k not in include:
                include.append(k)
        out["source_includes"] = include
    if body.get("source_excludes") is not None:
        out["source_excludes"] = [f for f in body["source_excludes"] if f not in keys]
    return out, keys, descending


def _element_string(element: Any) -> str | None:
    """A list element as the server reads it (``list_elements``)."""
    if isinstance(element, bool):
        return "true" if element else "false"
    if isinstance(element, (str, int, float)):
        return str(element)
    return None


def sort_value_of(value: str, descending: bool) -> str:
    """The value the server sorts a stored field value by: a JSON list (a
    multi-valued keyword) by its smallest element ascending and its largest
    descending, an empty list as missing (``""``)."""
    trimmed = value.strip()
    if not (value.startswith("[") and trimmed.endswith("]")):
        return value
    try:
        parsed = json.loads(trimmed)
    except ValueError:
        return value
    if not isinstance(parsed, list):
        return value
    elements = [s for s in (_element_string(e) for e in parsed) if s is not None]
    if not elements:
        return ""
    return max(elements) if descending else min(elements)


def _score_string(score: Any) -> str:
    if isinstance(score, float) and score.is_integer():
        return str(int(score))
    return repr(score) if isinstance(score, float) else str(score)


def cursor_for(hit: dict, keys: list[str], descending: list[bool] | None = None) -> list[str]:
    """The search_after cursor after ``hit``: the value the server sorted it
    by for each key (``sort_value_of`` for a list value)."""
    descending = descending or []
    sort_values = hit.get("sort")
    if isinstance(sort_values, list) and len(sort_values) == len(keys):
        return ["" if v is None else str(v) for v in sort_values]
    out = []
    for i, k in enumerate(keys):
        if k == "_id":
            out.append(hit.get("doc_id") or "")
        elif k == "_score":
            out.append(_score_string(hit.get("score") or 0))
        else:
            value = next((f.get("value") for f in hit.get("fields") or [] if f.get("name") == k), None)
            desc = i < len(descending) and descending[i]
            out.append(sort_value_of(value, desc) if isinstance(value, str) else "")
    return out


def search_all(transport: Any, namespace: str, body: dict, page_size: int | None = None) -> Iterator[dict]:
    """Yield every hit of ``body`` page by page; see ``KoshaClient.search_all``."""
    if page_size is None:
        page_size = int(body["max_results"]) if body.get("max_results") is not None else DEFAULT_PAGE_SIZE
    request, keys, descending = paged_request(body, page_size)
    path = ns_path(namespace, "search")
    cursor: list[str] | None = None
    while True:
        page = transport.request("POST", path, {**request, "search_after": cursor} if cursor else request)
        hits = page.get("results") or []
        yield from hits
        if len(hits) < page_size:
            return
        nxt = cursor_for(hits[-1], keys, descending)
        if cursor is not None and nxt == cursor:
            raise KoshaConfigError("search_all: the cursor did not advance (is a sort field stored and returned?)")
        cursor = nxt


# The request body is {"documents":[d1,d2,...]}: 16 bytes of envelope plus
# each document and the commas between them. Sizing each document as its
# bytes plus one counts one comma too many, so the envelope adds 15.
ENVELOPE_BYTES = len(b'{"documents":[]}') - 1


def bulk_index(
    transport: Any,
    namespace: str,
    documents: Iterable[dict],
    max_docs_per_batch: int = 500,
    max_bytes_per_batch: int = 8 * 1024 * 1024,
    concurrency: int = 2,
    on_error: str = "stop",
) -> dict:
    """Index ``documents`` in batches; see ``KoshaClient.bulk_index``."""
    if on_error not in ("stop", "continue"):
        raise KoshaConfigError("on_error must be 'stop' or 'continue'")
    path = ns_path(namespace, "documents")
    result: dict = {"indexed": 0, "batches": 0, "failures": []}
    lock = threading.Lock()
    state = {"stopped": False}
    inflight: dict[Future, set] = {}
    current: dict[str, tuple[dict, int]] = {}  # insertion-ordered; last occurrence wins
    current_bytes = 0

    def send(batch_index: int, docs: list[dict], ids: list[str]) -> None:
        try:
            res = transport.request("POST", path, {"documents": docs})
        except Exception as e:  # noqa: BLE001 - reported per batch
            with lock:
                result["failures"].append({"batch_index": batch_index, "ids": ids, "error": e})
                if on_error == "stop":
                    state["stopped"] = True
            return
        count = res.get("indexed_count") if isinstance(res, dict) else None
        with lock:
            result["indexed"] += count if isinstance(count, int) else len(docs)

    with ThreadPoolExecutor(max_workers=max(1, concurrency)) as pool:

        def dispatch() -> None:
            nonlocal current, current_bytes
            batch, current, current_bytes = current, {}, 0
            while len(inflight) >= max(1, concurrency):
                done, _ = wait(list(inflight), return_when=FIRST_COMPLETED)
                for f in done:
                    inflight.pop(f, None)
            with lock:
                if state["stopped"] or not batch:
                    return
                index = result["batches"]
                result["batches"] += 1
            ids = list(batch)
            fut = pool.submit(send, index, [d for d, _ in batch.values()], ids)
            inflight[fut] = set(ids)

        for doc in documents:
            with lock:
                if state["stopped"]:
                    break
            doc_id = doc["id"]
            size = len(encode_json(doc)) + 1  # the bytes sent, plus its comma
            if doc_id in current:
                old = current[doc_id][1]
                if ENVELOPE_BYTES + current_bytes - old + size <= max_bytes_per_batch:
                    current_bytes += size - old
                    current[doc_id] = (doc, size)
                    continue
                # The larger body no longer fits: drop the earlier occurrence
                # (never sent, and the later one wins) and place this one like
                # a new id, so the batch never grows past the cap.
                del current[doc_id]
                current_bytes -= old
            if current and (len(current) >= max_docs_per_batch or ENVELOPE_BYTES + current_bytes + size > max_bytes_per_batch):
                dispatch()
            # A later write to an id still in flight waits for it, so the
            # later occurrence always wins.
            blockers = [f for f, ids in inflight.items() if doc_id in ids and not f.done()]
            if blockers:
                if current:
                    dispatch()
                wait(blockers)
                with lock:
                    if state["stopped"]:
                        break
            current[doc_id] = (doc, size)
            current_bytes += size
        with lock:
            stopped = state["stopped"]
        if not stopped and current:
            dispatch()
        wait(list(inflight))

    result["failures"].sort(key=lambda f: f["batch_index"])
    if result["failures"] and on_error == "stop":
        raise BulkError(result)
    return result


def validate_namespace_name(name: str) -> str:
    """Validate and return a non-empty namespace name."""
    if not isinstance(name, str) or not name.strip():
        raise KoshaConfigError("namespace name must be a non-empty string")
    return name


def _apply_consistency(body: dict, consistency: str | None) -> dict:
    if consistency is None or "consistency" in body:
        return body
    return {**body, "consistency": consistency}


class Namespace:
    """Immutable handle on one Kosha namespace for the native ``/v1`` API."""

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

    def _call(
        self,
        method: str,
        action: str | None = None,
        body: Any = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        path = ns_path(self._name, action)
        if headers is not None:
            return self._transport.request(method, path, body, headers=headers)
        return self._transport.request(method, path, body)

    def put_schema(self, schema: dict, *, headers: dict[str, str] | None = None) -> dict:
        return self._call("POST", "schema", schema, headers=headers)

    def get_schema(self, *, headers: dict[str, str] | None = None) -> dict:
        return self._call("GET", "schema", headers=headers)

    def set_shards(self, shards: int, *, headers: dict[str, str] | None = None) -> dict:
        """Configure the shard count (1..=256) before the first write."""
        return self._call("POST", "shards", {"shards": validate_shard_count(shards)}, headers=headers)

    def upsert(
        self,
        documents: Sequence[dict],
        *,
        condition: dict | None = None,
        headers: dict[str, str] | None = None,
    ) -> dict:
        body: dict = {"documents": list(documents)}
        if condition is not None:
            body["condition"] = dict(condition)
        return self._call("POST", "documents", body, headers=headers)

    def merge(
        self,
        documents: Sequence[dict],
        *,
        condition: dict | None = None,
        headers: dict[str, str] | None = None,
    ) -> dict:
        body: dict = {"documents": list(documents)}
        if condition is not None:
            body["condition"] = dict(condition)
        return self._call("POST", "replace", body, headers=headers)

    def search(self, body: dict, *, headers: dict[str, str] | None = None) -> dict:
        return self._call(
            "POST", "search", _apply_consistency(body, self._consistency), headers=headers
        )

    def search_all(self, body: dict, page_size: int | None = None) -> Iterator[dict]:
        return search_all(
            self._transport,
            self._name,
            _apply_consistency(body, self._consistency),
            page_size=page_size,
        )

    def bulk_index(
        self,
        documents: Iterable[dict],
        max_docs_per_batch: int = 500,
        max_bytes_per_batch: int = 8 * 1024 * 1024,
        concurrency: int = 2,
        on_error: str = "stop",
    ) -> dict:
        return bulk_index(
            self._transport,
            self._name,
            documents,
            max_docs_per_batch=max_docs_per_batch,
            max_bytes_per_batch=max_bytes_per_batch,
            concurrency=concurrency,
            on_error=on_error,
        )

    def exists(self, ids: Sequence[str], *, headers: dict[str, str] | None = None) -> dict:
        return self._call("POST", "exists", {"ids": list(ids)}, headers=headers)

    def delete_by_query(
        self, body: dict, *, headers: dict[str, str] | None = None
    ) -> dict:
        return self._call("POST", "delete", body, headers=headers)

    def read(self, body: dict, *, headers: dict[str, str] | None = None) -> dict:
        return self._call("POST", "read", body, headers=headers)

    def flush(self, *, headers: dict[str, str] | None = None) -> dict:
        return self._call("POST", "flush", {}, headers=headers)

    def stats(self, *, headers: dict[str, str] | None = None) -> dict:
        return self._call("GET", "stats", headers=headers)

    def branch(self, name: str, *, headers: dict[str, str] | None = None) -> dict:
        return self._call("POST", "branch", {"name": name}, headers=headers)

    def list_branches(self, *, headers: dict[str, str] | None = None) -> dict:
        return self._call("GET", "branches", headers=headers)


class AsyncSearchIterator(AsyncIterator[dict]):
    """Cancellation-safe async ``search_after`` iterator sharing ``paged_request``."""

    def __init__(
        self,
        transport: Any,
        namespace: str,
        body: dict,
        page_size: int | None = None,
    ) -> None:
        validate_namespace_name(namespace)
        if page_size is None:
            page_size = (
                int(body["max_results"])
                if body.get("max_results") is not None
                else DEFAULT_PAGE_SIZE
            )
        request, keys, descending = paged_request(body, page_size)
        self._transport = transport
        self._path = ns_path(namespace, "search")
        self._request = request
        self._keys = keys
        self._descending = descending
        self._page_size = page_size
        self._cursor: list[str] | None = None
        self._buffer: collections.deque[dict] = collections.deque()
        self._exhausted = False
        self._closed = False
        self._inflight: asyncio.Task[Any] | None = None

    def __aiter__(self) -> AsyncSearchIterator:
        return self

    async def __aenter__(self) -> AsyncSearchIterator:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Stop pagination, cancel any in-flight page fetch, and drop buffered hits."""
        self._closed = True
        self._exhausted = True
        self._buffer.clear()
        task = self._inflight
        self._inflight = None
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except BaseException:
                pass

    async def __anext__(self) -> dict:
        while not self._buffer:
            if self._closed or self._exhausted:
                raise StopAsyncIteration
            payload = (
                {**self._request, "search_after": self._cursor}
                if self._cursor is not None
                else self._request
            )
            task = asyncio.create_task(self._transport.request("POST", self._path, payload))
            self._inflight = task
            try:
                page = await task
            except asyncio.CancelledError:
                self._closed = True
                self._exhausted = True
                self._buffer.clear()
                if not task.done():
                    task.cancel()
                    try:
                        await task
                    except BaseException:
                        pass
                raise
            finally:
                if self._inflight is task:
                    self._inflight = None

            if self._closed:
                raise StopAsyncIteration

            hits = page.get("results") or []
            if not hits:
                self._exhausted = True
                raise StopAsyncIteration

            self._buffer.extend(hits)
            if len(hits) < self._page_size:
                self._exhausted = True
            else:
                nxt = cursor_for(hits[-1], self._keys, self._descending)
                if self._cursor is not None and nxt == self._cursor:
                    self._exhausted = True
                    raise KoshaConfigError(
                        "search_all: the cursor did not advance "
                        "(is a sort field stored and returned?)"
                    )
                self._cursor = nxt
        return self._buffer.popleft()


def async_search_all(
    transport: Any, namespace: str, body: dict, page_size: int | None = None
) -> AsyncSearchIterator:
    """Async equivalent of ``search_all`` yielding hits page by page."""
    return AsyncSearchIterator(transport, namespace, body, page_size=page_size)


async def _iter_docs(
    documents: Iterable[dict] | AsyncIterable[dict],
) -> AsyncIterator[dict]:
    if hasattr(documents, "__aiter__"):
        async for doc in documents:  # type: ignore[union-attr]
            yield doc
    else:
        for doc in documents:  # type: ignore[union-attr]
            yield doc


async def async_bulk_index(
    transport: Any,
    namespace: str,
    documents: Iterable[dict] | AsyncIterable[dict],
    max_docs_per_batch: int = 500,
    max_bytes_per_batch: int = 8 * 1024 * 1024,
    concurrency: int = 2,
    on_error: str = "stop",
) -> dict:
    """Async equivalent of ``bulk_index`` with bounded concurrency and cancellation."""
    validate_namespace_name(namespace)
    if on_error not in ("stop", "continue"):
        raise KoshaConfigError("on_error must be 'stop' or 'continue'")
    path = ns_path(namespace, "documents")
    limit = max(1, int(concurrency))
    result: dict = {"indexed": 0, "batches": 0, "failures": []}
    stopped = False
    inflight: dict[asyncio.Task[None], set[str]] = {}
    current: dict[str, tuple[dict, int]] = {}
    current_bytes = 0

    async def send(batch_index: int, docs: list[dict], ids: list[str]) -> None:
        nonlocal stopped
        try:
            res = await transport.request("POST", path, {"documents": docs})
        except Exception as e:  # noqa: BLE001 - reported per batch
            result["failures"].append({"batch_index": batch_index, "ids": ids, "error": e})
            if on_error == "stop":
                stopped = True
            return
        count = res.get("indexed_count") if isinstance(res, dict) else None
        result["indexed"] += count if isinstance(count, int) else len(docs)

    async def dispatch() -> None:
        nonlocal current, current_bytes
        batch, current, current_bytes = current, {}, 0
        while len(inflight) >= limit:
            done, _ = await asyncio.wait(
                list(inflight), return_when=asyncio.FIRST_COMPLETED
            )
            for t in done:
                inflight.pop(t, None)
        if stopped or not batch:
            return
        index = result["batches"]
        result["batches"] += 1
        ids = list(batch)
        docs = [d for d, _ in batch.values()]
        task = asyncio.create_task(send(index, docs, ids))
        inflight[task] = set(ids)

    try:
        async for doc in _iter_docs(documents):
            if stopped:
                break
            doc_id = doc["id"]
            size = len(encode_json(doc)) + 1
            if doc_id in current:
                old = current[doc_id][1]
                if ENVELOPE_BYTES + current_bytes - old + size <= max_bytes_per_batch:
                    current_bytes += size - old
                    current[doc_id] = (doc, size)
                    continue
                del current[doc_id]
                current_bytes -= old
            if current and (
                len(current) >= max_docs_per_batch
                or ENVELOPE_BYTES + current_bytes + size > max_bytes_per_batch
            ):
                await dispatch()
            blockers = [t for t, ids in inflight.items() if doc_id in ids and not t.done()]
            if blockers:
                if current:
                    await dispatch()
                await asyncio.gather(*blockers)
                for t in blockers:
                    inflight.pop(t, None)
                if stopped:
                    break
            current[doc_id] = (doc, size)
            current_bytes += size
        if not stopped and current:
            await dispatch()
        if inflight:
            await asyncio.gather(*list(inflight))
            inflight.clear()
    except BaseException:
        stopped = True
        pending = [t for t in inflight if not t.done()]
        for t in pending:
            t.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        inflight.clear()
        raise

    result["failures"].sort(key=lambda f: f["batch_index"])
    if result["failures"] and on_error == "stop":
        raise BulkError(result)
    return result
