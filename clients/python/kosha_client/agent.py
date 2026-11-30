"""Agent tools over the native /v1 API (#584).

``AgentTools`` is the thin SDK behind the ``kosha-mcp`` server: one method
per tool an agent calls (``search``, ``semantic_search``, ``filter``,
``glob``, ``read``, ``count``, ``aggregate``, ``branch``, ``list_branches``,
``index_documents``, and the account calls ``account``, ``list_indexes``,
``create_index``, ``delete_index``, ``usage``, ``billing_link``,
``create_api_key``),
each taking plain JSON-able arguments and returning plain dicts sized for a
model's context window. Every hit carries its stable ``id`` and its ``path``
(when the document has one), so the agent can filter or read it next.

``AsyncAgentTools`` is the same tools over ``AsyncKoshaClient``: every method
is a coroutine and never blocks the event loop. Both share one
implementation: each tool is a generator that yields the requests it needs
(a ``_Call``) and returns its result, run by ``_drive`` (blocking) or
``_adrive`` (async). A tool's logic therefore exists once, whichever client
runs it.
"""

from __future__ import annotations

import functools
import inspect
import json
import os
from collections.abc import Generator
from datetime import datetime, timezone
from typing import Any, Callable, NamedTuple

from .native import KoshaConfigError, _is_descending, ns_path, sort_value_of
from .transport import KoshaRequestError

DEFAULT_MAX_RESULTS = 10
MAX_RESULTS_CAP = 100
DEFAULT_SNIPPET_CHARS = 500
DEFAULT_PATH_FIELD = "path"
# The field ``kosha-ingest`` stores extracted text in.
DEFAULT_TEXT_FIELD = "body"


class _Call(NamedTuple):
    """One request a tool needs: sent as ``request(method, path)`` or, with a
    body, ``request(method, path, body)``."""

    method: str
    path: str
    body: Any = None


# A tool's implementation: yields ``_Call``s, is sent each answer (or thrown
# its error), and returns the tool's result.
Steps = Generator[_Call, Any, Any]


def _send(request: Callable, call: _Call) -> Any:
    if call.body is None:
        return request(call.method, call.path)
    return request(call.method, call.path, call.body)


def _drive(steps: Steps, request: Callable) -> Any:
    """Run ``steps`` against a blocking ``request``."""
    try:
        call = next(steps)
        while True:
            try:
                answer = _send(request, call)
            except Exception as e:  # noqa: BLE001 - handed to the tool, which may recover
                call = steps.throw(e)
            else:
                call = steps.send(answer)
    except StopIteration as done:
        return done.value


async def _adrive(steps: Steps, request: Callable) -> Any:
    """Run ``steps`` against an async ``request``; cancellation propagates."""
    try:
        call = next(steps)
        while True:
            try:
                answer = await _send(request, call)
            except Exception as e:  # noqa: BLE001 - handed to the tool, which may recover
                call = steps.throw(e)
            else:
                call = steps.send(answer)
    except StopIteration as done:
        return done.value


# The public tool methods, in definition order; ``AsyncAgentTools`` gets a
# coroutine version of each.
_TOOLS: list[str] = []


def _tool(steps_fn: Callable[..., Steps]) -> Callable[..., Any]:
    """The blocking tool method for the generator ``steps_fn`` (``_search``
    becomes ``search``), with its signature and docstring."""
    name = steps_fn.__name__.lstrip("_")

    @functools.wraps(steps_fn)
    def method(self: AgentTools, *args: Any, **kwargs: Any) -> Any:
        return _drive(steps_fn(self, *args, **kwargs), self._transport.request)

    method.__name__ = method.__qualname__ = name
    method.__signature__ = _result_signature(steps_fn)  # type: ignore[attr-defined]
    method._steps = steps_fn  # type: ignore[attr-defined]
    _TOOLS.append(name)
    return method


def _result_signature(steps_fn: Callable[..., Steps]) -> inspect.Signature:
    # The method returns what the generator returns (a dict), not a generator.
    return inspect.signature(steps_fn).replace(return_annotation="dict")


class AgentTools:
    """Budgeted agent-facing calls against one Kosha server.

    ``client`` is a ``KoshaClient`` (built from ``KOSHA_HOST`` /
    ``KOSHA_API_KEY`` when omitted). ``namespace`` is used when a call names
    none (default ``KOSHA_NAMESPACE``). Hits are capped at
    ``max_results_cap`` per call and each stored string at ``snippet_chars``
    characters; vectors are never returned.
    """

    def __init__(
        self,
        client: Any = None,
        namespace: str | None = None,
        max_results_cap: int = MAX_RESULTS_CAP,
        snippet_chars: int = DEFAULT_SNIPPET_CHARS,
        path_field: str = DEFAULT_PATH_FIELD,
        text_field: str = DEFAULT_TEXT_FIELD,
    ) -> None:
        if client is None:
            from .client import KoshaClient

            client = KoshaClient(api_key=os.environ.get("KOSHA_API_KEY"))
        self._transport = client._transport
        self.namespace = namespace or os.environ.get("KOSHA_NAMESPACE") or None
        self.max_results_cap = max_results_cap
        self.snippet_chars = snippet_chars
        self.path_field = path_field
        self.text_field = text_field

    # ── Retrieval ─────────────────────────────────────────────────────────

    def _search(
        self,
        query: str,
        namespace: str | None = None,
        filter: dict | None = None,
        fields: list[str] | None = None,
        max_results: int = DEFAULT_MAX_RESULTS,
        include_fields: list[str] | None = None,
    ) -> Steps:
        """BM25 search for ``query``, optionally restricted by ``filter`` and
        to the Text ``fields`` named."""
        if not query:
            raise KoshaConfigError("search: `query` must be non-empty; use filter() for no query")
        body: dict[str, Any] = {"query_text": query}
        if fields:
            body["fields"] = list(fields)
        return (yield from self._hits(namespace, body, filter, max_results, include_fields))

    search = _tool(_search)

    def _semantic_search(
        self,
        field: str,
        query: str | None = None,
        vector: list[float] | None = None,
        namespace: str | None = None,
        filter: dict | None = None,
        k: int = DEFAULT_MAX_RESULTS,
        hybrid: bool = False,
        include_fields: list[str] | None = None,
    ) -> Steps:
        """Nearest neighbours on the Vector ``field``, for ``vector`` or for
        ``query`` embedded by the field's server-side embedder. ``hybrid``
        also runs ``query`` as BM25 and fuses both lists with RRF."""
        if hybrid and not query:
            raise KoshaConfigError("semantic_search: `hybrid` needs `query`")
        if not hybrid and (query is None) == (vector is None):
            raise KoshaConfigError("semantic_search: set exactly one of `query` and `vector`")
        k = self._cap(k)
        knn: dict[str, Any] = {"field": field, "k": k}
        if vector is not None:
            knn["vector"] = [float(x) for x in vector]
        else:
            knn["query_text"] = query
        if filter:
            # Filtered inside the probe: a top-level filter with no query
            # text would also return the filter's non-neighbours.
            knn["filter"] = _normalize_filter(filter)
        body: dict[str, Any] = {
            "query_text": query if hybrid else "",
            "knn": knn,
            "mode": "hybrid" if hybrid else "semantic",
        }
        return (yield from self._hits(namespace, body, filter if hybrid else None, k, include_fields))

    semantic_search = _tool(_semantic_search)

    def _filter(
        self,
        filter: dict,
        namespace: str | None = None,
        sort: list | None = None,
        max_results: int = DEFAULT_MAX_RESULTS,
        search_after: list | None = None,
        include_fields: list[str] | None = None,
    ) -> Steps:
        """Documents matching ``filter`` (term/terms/range/prefix/glob/bool/
        exists/...), with no scoring. ``sort`` and ``search_after`` page."""
        if not isinstance(filter, dict) or not filter:
            raise KoshaConfigError("filter: `filter` must be a non-empty object")
        body: dict[str, Any] = {"query_text": ""}
        keys: list[str] = []
        descending: list[bool] = []
        if sort:
            sort = list(sort)
            keys = [k if isinstance(k, str) else next(iter(k), "") for k in sort]
            # A unique tie-breaker, so a page boundary inside a run of equal
            # sort values neither skips nor repeats documents; not under a
            # caller's own cursor of one value per requested key.
            if "_id" not in keys and (not search_after or len(search_after) > len(keys)):
                sort.append({"_id": {"order": "asc"}})
                keys.append("_id")
            descending = [isinstance(e, dict) and _is_descending(e, k) for e, k in zip(sort, keys)]
            body["sort"] = sort
            if include_fields:
                include_fields = list(include_fields) + [k for k in keys if not k.startswith("_")]
        if search_after:
            body["search_after"] = [str(v) for v in search_after]
        return (
            yield from self._hits(namespace, body, filter, max_results, include_fields, keys, descending)
        )

    filter = _tool(_filter)

    def _glob(
        self,
        pattern: str,
        namespace: str | None = None,
        case_insensitive: bool = False,
        max_results: int = DEFAULT_MAX_RESULTS,
        search_after: list | None = None,
        include_fields: list[str] | None = None,
    ) -> Steps:
        """Documents whose path matches the gitignore-style ``pattern``
        (``/contracts/**/*.pdf``), in path order. Hits carry only ``id`` and
        ``path`` unless ``include_fields`` names more; ``search_after`` pages."""
        if not isinstance(pattern, str) or not pattern:
            raise KoshaConfigError("glob: `pattern` must be a non-empty string")
        clause: dict[str, Any] = {"value": pattern}
        if case_insensitive:
            clause["case_insensitive"] = True
        return (
            yield from self._filter(
                {"glob": {self.path_field: clause}},
                namespace,
                sort=[{self.path_field: {"order": "asc"}}],
                max_results=max_results,
                search_after=search_after,
                include_fields=include_fields or [self.path_field],
            )
        )

    glob = _tool(_glob)

    def _ls(
        self,
        prefix: str = "/",
        namespace: str | None = None,
        filter: dict | None = None,
        limit: int = DEFAULT_MAX_RESULTS,
        max_scan: int = 10_000,
    ) -> Steps:
        """Directory-style listing under ``prefix``: immediate subdirectories
        (with document counts) and direct files, sorted directories-first.
        Composes with an optional ``filter`` clause."""
        if not isinstance(prefix, str):
            raise KoshaConfigError("ls: `prefix` must be a string")
        clean = prefix.strip().strip("/")
        dir_prefix = f"/{clean}/" if clean else "/"
        cap = self._cap(limit)
        scan_budget = max(1, int(max_scan))

        prefix_clause: dict[str, Any] = {"prefix": {self.path_field: dir_prefix}}
        if filter:
            effective_filter: dict[str, Any] = {
                "bool": {"must": [prefix_clause, filter]}
            }
        else:
            effective_filter = prefix_clause

        dirs: dict[str, int] = {}
        files: list[dict[str, Any]] = []
        cursor: list | None = None
        scanned = 0
        truncated_scan = False

        while scanned < scan_budget:
            page_size = min(self.max_results_cap, scan_budget - scanned)
            page = yield from self._filter(
                effective_filter,
                namespace,
                sort=[{self.path_field: {"order": "asc"}}],
                max_results=page_size,
                search_after=cursor,
                include_fields=[self.path_field],
            )
            hits = page.get("hits") or []
            if not hits:
                break
            for hit in hits:
                scanned += 1
                p = hit.get("path")
                if not isinstance(p, str) or not p.startswith(dir_prefix):
                    continue
                rest = p[len(dir_prefix) :]
                if not rest:
                    continue
                if "/" in rest:
                    child = rest.split("/", 1)[0]
                    dirs[child] = dirs.get(child, 0) + 1
                else:
                    files.append(
                        {"kind": "file", "name": rest, "path": p, "id": hit.get("id", "")}
                    )
            next_cursor = page.get("next_search_after")
            if not next_cursor or len(hits) < page_size:
                break
            if scanned >= scan_budget:
                truncated_scan = True
                break
            cursor = next_cursor

        dir_entries = [
            {"kind": "dir", "name": name, "path": f"{dir_prefix}{name}/", "count": count}
            for name, count in sorted(dirs.items())
        ]
        file_entries = sorted(files, key=lambda f: (f["name"], f["id"]))
        entries = dir_entries + file_entries
        return {
            "prefix": dir_prefix,
            "entries": entries[:cap],
            "total_entries": len(entries),
            "scanned": scanned,
            "truncated": truncated_scan or len(entries) > cap,
        }

    ls = _tool(_ls)

    def _read(
        self,
        id: str | None = None,
        path: str | None = None,
        namespace: str | None = None,
        field: str | None = None,
        start_line: int | None = None,
        end_line: int | None = None,
        page: int | None = None,
        byte_start: int | None = None,
        byte_end: int | None = None,
        max_bytes: int | None = None,
    ) -> Steps:
        """One stored field of one document (by ``id`` or ``path``), whole or
        as lines ``start_line``..``end_line`` (1-based, inclusive), one
        ``page``, or bytes ``byte_start``..``byte_end``. A cut longer than
        ``max_bytes`` comes back ``truncated``: read on from ``byte_end``."""
        if (id is None) == (path is None):
            raise KoshaConfigError("read: set exactly one of `id` and `path`")
        body: dict[str, Any] = {"field": field or self.text_field}
        if id is not None:
            body["id"] = str(id)
        else:
            body["path"] = path
            body["path_field"] = self.path_field
        lines = start_line is not None or end_line is not None
        byte_range = byte_start is not None or byte_end is not None
        if lines + (page is not None) + byte_range > 1:
            raise KoshaConfigError("read: set at most one of lines, `page` and bytes")
        if lines:
            body["lines"] = _range(start_line if start_line is not None else 1, end_line)
        elif page is not None:
            body["page"] = int(page)
        elif byte_range:
            body["bytes"] = _range(byte_start or 0, byte_end)
        if max_bytes is not None:
            body["max_bytes"] = int(max_bytes)
        return (yield self._post(namespace, "read", body))

    read = _tool(_read)

    def _count(
        self,
        filter: dict | None = None,
        query: str = "",
        namespace: str | None = None,
    ) -> Steps:
        """The exact number of documents matching ``query`` and ``filter``
        (every live document when both are empty)."""
        body = self._body(query, filter or _match_all(query), 0)
        body["exact_total_hits"] = True
        res = yield self._post(namespace, "search", body)
        return {"count": res.get("total_hits", 0), "relation": res.get("total_hits_relation", "eq")}

    count = _tool(_count)

    def _aggregate(
        self,
        aggs: dict,
        filter: dict | None = None,
        query: str = "",
        namespace: str | None = None,
    ) -> Steps:
        """Aggregations (``terms``, ``range``, ``date_histogram``, ``stats``,
        ...) over the documents matching ``query`` and ``filter``."""
        if not isinstance(aggs, dict) or not aggs:
            raise KoshaConfigError("aggregate: `aggs` must be a non-empty object")
        body = self._body(query, filter or _match_all(query), 0)
        body["aggs"] = aggs
        res = yield self._post(namespace, "search", body)
        return {
            "aggregations": res.get("aggregations") or {},
            "total_hits": res.get("total_hits", 0),
            "total_hits_relation": res.get("total_hits_relation", "eq"),
        }

    aggregate = _tool(_aggregate)

    # ── Branches and writes ───────────────────────────────────────────────

    def _branch(self, name: str, namespace: str | None = None) -> Steps:
        """A copy-on-write branch of the namespace, named ``name``: a new
        namespace to write to without changing the parent (needs an
        ``admin`` key)."""
        return (yield self._post(namespace, "branch", {"name": name}))

    branch = _tool(_branch)

    def _list_branches(self, namespace: str | None = None) -> Steps:
        """The namespace's branches."""
        return (yield _Call("GET", ns_path(self._ns(namespace), "branches")))

    list_branches = _tool(_list_branches)

    def _index_documents(
        self,
        documents: list[dict],
        namespace: str | None = None,
        keyword_fields: list[str] | None = None,
        flush: bool = True,
    ) -> Steps:
        """Upsert ``documents``, each ``{"id": ..., "fields": {name: value}}``.
        Strings are Text unless named in ``keyword_fields`` (the path field
        always is); numbers, booleans and numeric lists (vectors) are typed
        from their value. ``flush`` makes them searchable before returning."""
        if not documents:
            raise KoshaConfigError("index_documents: `documents` must be non-empty")
        keywords = set(keyword_fields or ()) | {self.path_field}
        docs = []
        for doc in documents:
            if not isinstance(doc, dict) or not doc.get("id") or not isinstance(doc.get("fields"), dict):
                raise KoshaConfigError(
                    'index_documents: every document is {"id": "...", "fields": {...}}'
                )
            docs.append(
                {
                    "id": str(doc["id"]),
                    "fields": [_encode_field(k, v, k in keywords) for k, v in doc["fields"].items()],
                }
            )
        ns = self._ns(namespace)
        res = yield self._post(ns, "documents", {"documents": docs})
        if flush:
            yield self._post(ns, "flush", {})
        return {"indexed": res.get("indexed_count", len(docs)), "flushed": flush}

    index_documents = _tool(_index_documents)

    # ── Account and indexes ───────────────────────────────────────────────

    def _account(self) -> Steps:
        """The caller's tenant, plan and account standing (``GET
        /v1/billing``). ``{"billing": "off"}`` when the server bills nothing."""
        try:
            res = yield _Call("GET", "v1/billing")
        except KoshaRequestError as e:
            if e.status_code == 404:
                return {"billing": "off"}
            raise
        keys = ("tenant", "plan", "state", "kind", "period", "free_tier_exceeded", "accrued")
        return {k: res[k] for k in keys if k in res}

    account = _tool(_account)

    def _list_indexes(self) -> Steps:
        """The caller's indexes (namespaces) with document counts."""
        res = yield _Call("GET", "v1/namespaces")
        return {
            "indexes": [
                {"name": n.get("name"), "documents": n.get("documents")}
                for n in res.get("namespaces", [])
            ]
        }

    list_indexes = _tool(_list_indexes)

    def _create_index(self, name: str, schema: dict | None = None) -> Steps:
        """Create the index ``name``, with an optional Kosha schema
        (``{"fields": {"title": {"type": "Text"}, ...}}``). Writing documents
        to a missing index also creates it."""
        if not name:
            raise KoshaConfigError("create_index: `name` must be non-empty")
        body: dict[str, Any] = {"namespace": name}
        if schema:
            body["schema"] = schema
        res = yield _Call("POST", "v1/namespaces", body)
        return {"index": res.get("id", name), "created_at": res.get("created_at")}

    create_index = _tool(_create_index)

    def _delete_index(self, name: str) -> Steps:
        """Delete the index ``name`` and every document in it. Permanent."""
        if not name:
            raise KoshaConfigError("delete_index: `name` must be non-empty")
        res = yield _Call("DELETE", ns_path(name))
        return {"index": name, "deleted": bool(res.get("acknowledged", True))}

    delete_index = _tool(_delete_index)

    def _usage(self) -> Steps:
        """Metered usage this billing period (the UTC calendar month to
        date), total and per index (``GET /v1/usage``)."""
        now = datetime.now(timezone.utc)
        start = int(now.replace(day=1, hour=0, minute=0, second=0, microsecond=0).timestamp())
        res = yield _Call("GET", f"v1/usage?from={start}")
        return {k: res[k] for k in ("tenant", "from", "to", "total", "namespaces") if k in res}

    usage = _tool(_usage)

    def _billing_link(self, kind: str = "auto", return_url: str | None = None) -> Steps:
        """A hosted billing page: ``checkout`` (add a payment method or
        upgrade), ``portal`` (invoices, cards, cancel), or ``auto`` (the
        portal once the account has a billing customer, else checkout)."""
        if kind not in ("auto", "checkout", "portal"):
            raise KoshaConfigError("billing_link: `kind` is auto, checkout or portal")
        if kind in ("auto", "portal"):
            body = {"return_url": return_url} if return_url else {}
            try:
                res = yield _Call("POST", "v1/billing/portal", body)
                return {"kind": "portal", "url": res.get("url")}
            except KoshaRequestError as e:
                if kind == "portal" or e.status_code >= 500 or e.status_code == 0:
                    raise
        body = {"success_url": return_url, "cancel_url": return_url} if return_url else {}
        res = yield _Call("POST", "v1/billing/checkout", body)
        return {"kind": "checkout", "url": res.get("url")}

    billing_link = _tool(_billing_link)

    def _create_api_key(
        self,
        description: str = "",
        scopes: list[str] | None = None,
        indexes: list[str] | None = None,
        expires_at: int | None = None,
    ) -> Steps:
        """Mint an API key for the caller's tenant. ``scopes`` from
        ``read``, ``write``, ``admin`` (default ``read``); ``indexes`` limits
        it to those namespaces; ``expires_at`` is Unix seconds. The secret is
        in the result once and cannot be read again."""
        body: dict[str, Any] = {"description": description, "scopes": list(scopes or ["read"])}
        if indexes is not None:
            body["namespaces"] = list(indexes)
        if expires_at is not None:
            body["expires_at"] = int(expires_at)
        return (yield _Call("POST", "v1/api-keys", body))

    create_api_key = _tool(_create_api_key)

    # ── Internals ─────────────────────────────────────────────────────────

    def _ns(self, namespace: str | None) -> str:
        ns = namespace or self.namespace
        if not ns:
            raise KoshaConfigError(
                "no namespace: pass one (`index` in kosha-mcp) or set KOSHA_NAMESPACE"
            )
        return ns

    def _post(self, namespace: str | None, action: str, body: dict) -> _Call:
        return _Call("POST", ns_path(self._ns(namespace), action), body)

    def _cap(self, n: int) -> int:
        return max(1, min(int(n), self.max_results_cap))

    def _body(self, query: str, filter: dict | None, max_results: int) -> dict:
        body: dict[str, Any] = {"query_text": query or "", "max_results": max_results}
        if filter:
            body["filter"] = _normalize_filter(filter)
        return body

    def _hits(
        self,
        namespace: str | None,
        body: dict,
        filter: dict | None,
        max_results: int,
        include_fields: list[str] | None,
        sort_keys: list[str] | None = None,
        sort_descending: list[bool] | None = None,
    ) -> Steps:
        body = {**self._body(body.get("query_text", ""), filter, self._cap(max_results)), **body}
        if include_fields:
            body["source_includes"] = sorted(set(include_fields) | {self.path_field})
        res = yield self._post(namespace, "search", body)
        results = res.get("results", [])
        out = {
            "total_hits": res.get("total_hits", 0),
            "total_hits_relation": res.get("total_hits_relation", "eq"),
            "hits": [self._hit(h) for h in results],
        }
        if sort_keys and results and len(results) >= body["max_results"]:
            out["next_search_after"] = _sort_values(results[-1], sort_keys, sort_descending or [])
        return out

    def _hit(self, raw: dict) -> dict:
        hit: dict[str, Any] = {"id": raw.get("doc_id", ""), "score": raw.get("score", 0.0)}
        fields: dict[str, Any] = {}
        truncated: list[str] = []
        for f in raw.get("fields", []):
            name, kind, value = f.get("name"), f.get("field_type"), f.get("value", "")
            if kind == "Vector":
                continue
            if name == self.path_field:
                hit["path"] = value
                continue
            if isinstance(value, str) and len(value) > self.snippet_chars:
                value = value[: self.snippet_chars]
                truncated.append(name)
            fields[name] = _decode(value, kind)
        hit["fields"] = fields
        if truncated:
            hit["truncated_fields"] = truncated
        if raw.get("highlight"):
            hit["highlight"] = raw["highlight"]
        return hit


class AsyncAgentTools(AgentTools):
    """``AgentTools`` over ``AsyncKoshaClient``: every tool method is a
    coroutine with the same arguments and result, and never blocks the event
    loop. ``client`` is an ``AsyncKoshaClient`` (built from ``KOSHA_HOST`` /
    ``KOSHA_API_KEY`` when omitted, and then closed by ``aclose``).

    Use ``async with AsyncAgentTools(...) as tools`` or ``await
    tools.aclose()`` to release the client's connections.
    """

    def __init__(
        self,
        client: Any = None,
        namespace: str | None = None,
        max_results_cap: int = MAX_RESULTS_CAP,
        snippet_chars: int = DEFAULT_SNIPPET_CHARS,
        path_field: str = DEFAULT_PATH_FIELD,
        text_field: str = DEFAULT_TEXT_FIELD,
        *,
        owns_client: bool | None = None,
    ) -> None:
        if client is None:
            from .async_client import AsyncKoshaClient

            client = AsyncKoshaClient(api_key=os.environ.get("KOSHA_API_KEY"))
            owns_client = True if owns_client is None else owns_client
        super().__init__(
            client, namespace, max_results_cap, snippet_chars, path_field, text_field
        )
        self._client = client
        self._owns_client = bool(owns_client)

    async def aclose(self) -> None:
        """Close the client if these tools own it (built it, or were given
        ``owns_client=True``); a shared client is left open."""
        if self._owns_client and hasattr(self._client, "aclose"):
            await self._client.aclose()

    async def __aenter__(self) -> AsyncAgentTools:
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.aclose()


def _async_tool(name: str) -> Callable[..., Any]:
    steps_fn = getattr(AgentTools, name)._steps

    @functools.wraps(steps_fn)
    async def method(self: AsyncAgentTools, *args: Any, **kwargs: Any) -> Any:
        return await _adrive(steps_fn(self, *args, **kwargs), self._transport.request)

    method.__name__ = method.__qualname__ = name
    method.__signature__ = _result_signature(steps_fn)  # type: ignore[attr-defined]
    return method


for _name in _TOOLS:
    setattr(AsyncAgentTools, _name, _async_tool(_name))
del _name


def _sort_values(raw: dict, keys: list[str], descending: list[bool]) -> list[str]:
    """The hit's raw (untruncated) value the server sorted it by for each
    sort key: the ``search_after`` cursor for the next page."""
    stored = {f.get("name"): f.get("value") for f in raw.get("fields", [])}
    values = []
    for i, key in enumerate(keys):
        if key == "_id":
            value = raw.get("doc_id", "")
        elif key == "_score":
            value = raw.get("score", 0.0)
        else:
            # A document without the field sorts as missing, which the
            # cursor "" denotes.
            value = stored.get(key, "")
            if isinstance(value, str):
                # A list value sorts by its smallest element (largest when
                # descending), not by its JSON text.
                value = sort_value_of(value, i < len(descending) and descending[i])
        values.append(str(value))
    return values


def _range(start: int, end: int | None) -> dict:
    out: dict[str, int] = {"start": int(start)}
    if end is not None:
        out["end"] = int(end)
    return out


def _match_all(query: str) -> dict | None:
    # With no query text, a search matches only what a filter selects.
    return None if query else {"match_all": {}}


_VALUE_CLAUSES = ("term", "terms", "range", "prefix")


def _normalize_filter(clause: Any) -> Any:
    """Kosha filter values are strings; models write ``{"range": {"year":
    {"gte": 2024}}}``. Numbers inside value clauses become strings."""
    if isinstance(clause, list):
        return [_normalize_filter(c) for c in clause]
    if not isinstance(clause, dict):
        return clause
    return {
        k: _stringify_numbers(v) if k in _VALUE_CLAUSES else _normalize_filter(v)
        for k, v in clause.items()
    }


def _stringify_numbers(value: Any) -> Any:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, list):
        return [_stringify_numbers(v) for v in value]
    if isinstance(value, dict):
        return {k: _stringify_numbers(v) for k, v in value.items()}
    return value


def _encode_field(name: str, value: Any, keyword: bool) -> dict:
    if isinstance(value, bool):
        kind, text = "Boolean", "true" if value else "false"
    elif isinstance(value, int):
        kind, text = "Integer", str(value)
    elif isinstance(value, float):
        kind, text = "Float", repr(value)
    elif isinstance(value, str):
        kind, text = ("Keyword" if keyword else "Text"), value
    elif isinstance(value, (list, tuple)) and value and all(
        isinstance(x, (int, float)) and not isinstance(x, bool) for x in value
    ):
        kind, text = "Vector", json.dumps([float(x) for x in value])
    else:
        raise KoshaConfigError(
            f"index_documents: field {name!r} must be a string, number, boolean or numeric vector"
        )
    return {"name": name, "field_type": kind, "value": text}


def _decode(value: str, kind: str | None) -> Any:
    try:
        if kind == "Integer":
            return int(value)
        if kind == "Float":
            return float(value)
    except ValueError:
        return value
    if kind == "Boolean":
        return value == "true"
    return value
