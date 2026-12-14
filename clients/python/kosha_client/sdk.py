"""The native Kosha SDK: ordinary documents in, ordinary documents out.

``Kosha`` / ``AsyncKosha`` and their immutable ``Namespace`` handles are the
contract in ``clients/SDK.md`` (issues #591-#596), shared with the
TypeScript and Go SDKs. ``KoshaClient`` remains the OpenSearch
compatibility adapter; ``Namespace.native`` is the wire-level escape hatch.
"""

from __future__ import annotations

import asyncio
import urllib.parse
from collections.abc import AsyncIterable, AsyncIterator, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from . import documents as D
from . import filters as F
from . import native
from .async_transport import AsyncTransport
from .native import KoshaConfigError, ns_path, validate_namespace_name
from .transport import (
    DEFAULT_BASE_DELAY_MS,
    DEFAULT_MAX_DELAY_MS,
    DEFAULT_MAX_RETRY_AFTER_MS,
    DEFAULT_TOTAL_BUDGET_MS,
    KoshaRequestError,
    Transport,
    resolve_connection_config,
)

__all__ = ["Kosha", "AsyncKosha", "Namespace", "AsyncNamespace", "MAX_SEARCH_MANY_CONCURRENCY", "NATURAL_LANGUAGE_SCHEMA"]

#: A namespace schema for agent memory and natural-language questions:
#: standard tokenizing, English stopwords and stemming on every Text field,
#: and match-any queries (documents matching more words rank higher). Pass
#: it to ``create(schema=...)``, merged with ``fields`` as needed.
NATURAL_LANGUAGE_SCHEMA: dict = {"default_analyzer": ["standard", "stop", "stem"], "default_operator": "or"}

OPERATORS = ("and", "or")

CONSISTENCY = ("strong", "eventual")
RERANK_KEYS = {"provider", "model", "field", "query", "top_n", "timeout_ms"}
MAX_SEARCH_MANY_CONCURRENCY = 32
_SEARCH_KWARGS = {
    "filter", "fields", "select", "limit", "offset", "sort", "highlight", "highlight_tags",
    "operator", "rerank", "consistency", "exact_total", "timings",
}


def _check_consistency(value: str | None) -> str | None:
    if value is not None and value not in CONSISTENCY:
        raise KoshaConfigError("consistency must be 'strong', 'eventual' or None")
    return value


def _positive(name: str, value: Any, *, zero: bool = False) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < (0 if zero else 1):
        raise KoshaConfigError(f"{name} must be an integer >= {0 if zero else 1}, got {value!r}")
    return value


def _str_list(name: str, value: Any) -> list[str]:
    if isinstance(value, str):
        value = [value]
    items = list(value)
    if not all(isinstance(v, str) and v for v in items):
        raise KoshaConfigError(f"{name} must be a list of non-empty strings")
    return items


def _rerank(value: Any) -> dict:
    if not isinstance(value, Mapping):
        raise KoshaConfigError("rerank must be a dict like {'provider': 'cohere', 'model': ..., 'field': 'body'}")
    unknown = set(value) - RERANK_KEYS
    if unknown:
        raise KoshaConfigError(f"rerank: unsupported option(s) {sorted(unknown)}")
    return dict(value)


def _sort(value: Any) -> list[dict]:
    out = []
    for entry in [value] if isinstance(value, (str, Mapping)) else list(value):
        if isinstance(entry, str):
            desc = entry.startswith("-")
            out.append({entry.lstrip("-"): {"order": "desc" if desc else "asc"}})
        elif isinstance(entry, Mapping) and len(entry) == 1:
            out.append(dict(entry))
        else:
            raise KoshaConfigError(f"sort entries are 'field', '-field' or {{field: {{order}}}}, got {entry!r}")
    return out


def search_body(
    text: str = "",
    *,
    filter: Any = None,
    fields: Any = None,
    select: Any = None,
    limit: int = 10,
    offset: int = 0,
    sort: Any = None,
    highlight: Any = None,
    highlight_tags: Sequence[str] | None = None,
    operator: str | None = None,
    rerank: Any = None,
    consistency: str | None = None,
    exact_total: bool = False,
    timings: bool = False,
) -> dict:
    """The native search body for the ordinary search options (shared by every helper).

    ``operator`` is how the words of ``text`` combine: ``"and"`` (every word
    must match) or ``"or"`` (any word; documents matching more words rank
    higher). Unset: the namespace schema's ``default_operator``, else
    ``"and"``. ``highlight_tags=(pre, post)`` replaces the default
    ``("<b>", "</b>")``; ``("", "")`` gives plain-text snippets."""
    if not isinstance(text, str):
        raise KoshaConfigError("search text must be a string")
    body: dict = {"query_text": text, "max_results": _positive("limit", limit, zero=True)}
    if filter is not None:
        body["filter"] = F.normalize(filter)
    elif not text:
        body["filter"] = {"match_all": {}}
    if fields is not None:
        body["fields"] = _str_list("fields", fields)
    if select is not None:
        body["source_includes"] = _str_list("select", select)
    if _positive("offset", offset, zero=True):
        body["from"] = offset
    if sort is not None:
        body["sort"] = _sort(sort)
    if highlight is not None:
        body["highlight"] = {"fields": {f: {} for f in _str_list("highlight", highlight)}}
    if highlight_tags is not None:
        if highlight is None:
            raise KoshaConfigError("highlight_tags needs highlight= (the fields to highlight)")
        tags = list(highlight_tags) if not isinstance(highlight_tags, str) else []
        if len(tags) != 2 or not all(isinstance(t, str) for t in tags):
            raise KoshaConfigError("highlight_tags is (pre, post), e.g. ('<mark>', '</mark>')")
        body["highlight"]["pre_tags"], body["highlight"]["post_tags"] = [tags[0]], [tags[1]]
    if operator is not None:
        if operator not in OPERATORS:
            raise KoshaConfigError(f"operator is 'and' or 'or', got {operator!r}")
        body["operator"] = operator
    if rerank is not None:
        body["rerank"] = _rerank(rerank)
    if _check_consistency(consistency) is not None:
        body["consistency"] = consistency
    if exact_total:
        body["exact_total_hits"] = True
    if timings:
        body["timings"] = True
    return body


def knn_clause(field: str, *, text: str | None, vector: Any, k: int, num_candidates: int | None, filter: Any) -> dict:
    if not isinstance(field, str) or not field:
        raise KoshaConfigError("semantic search needs the vector field name")
    if (text is None) == (vector is None):
        raise KoshaConfigError(
            "semantic search needs exactly one of text= (embedded by the namespace's configured "
            "model; see put_schema) and vector="
        )
    knn: dict = {"field": field, "k": _positive("k", k)}
    if text is not None:
        if not isinstance(text, str) or not text:
            raise KoshaConfigError("semantic text must be a non-empty string")
        knn["query_text"] = text
    else:
        vec = list(vector)
        if not vec or not all(D._is_number(x) for x in vec):
            raise KoshaConfigError("vector must be a non-empty list of numbers")
        knn["vector"] = [float(x) for x in vec]
    if num_candidates is not None:
        knn["num_candidates"] = _positive("num_candidates", num_candidates)
    if filter is not None:
        knn["filter"] = F.normalize(filter)
    return knn


def _apply_default_consistency(body: dict, default: str | None) -> dict:
    if default is not None and "consistency" not in body:
        body = {**body, "consistency": default}
    return body


def _outcome(index: int, result: Any = None, error: BaseException | None = None) -> dict:
    if error is not None:
        return {"index": index, "ok": False, "error": error}
    return {"index": index, "ok": True, "result": result}


def _many_concurrency(concurrency: int) -> int:
    _positive("concurrency", concurrency)
    if concurrency > MAX_SEARCH_MANY_CONCURRENCY:
        raise KoshaConfigError(f"concurrency is at most {MAX_SEARCH_MANY_CONCURRENCY}")
    return concurrency


def _query_kwargs(query: Any) -> tuple[str, dict]:
    if isinstance(query, str):
        return query, {}
    if not isinstance(query, Mapping):
        raise KoshaConfigError("search_many queries are strings or dicts of search() arguments")
    q = dict(query)
    text = q.pop("text", "")
    unknown = set(q) - _SEARCH_KWARGS
    if unknown:
        raise KoshaConfigError(f"search_many: unsupported option(s) {sorted(unknown)}")
    return text, q


class _Plan:
    """Request builders and response decoders shared by sync and async handles."""

    def __init__(self, name: str, types: Mapping[str, str] | None, consistency: str | None) -> None:
        self.name = validate_namespace_name(name)
        self.types = D.normalize_types(types)
        self.consistency = _check_consistency(consistency)

    def path(self, action: str | None = None) -> str:
        return ns_path(self.name, action)

    def encode(self, docs: Any, *, partial: bool = False) -> list[dict]:
        if isinstance(docs, Mapping):
            docs = [docs]
        return [D.encode_document(d, self.types, partial=partial) for d in docs]

    def body(self, body: dict) -> dict:
        return _apply_default_consistency(body, self.consistency)

    @staticmethod
    def write_result(raw: Any, count: int) -> dict:
        written = raw.get("indexed_count", count) if isinstance(raw, Mapping) else count
        out: dict = {"written": written}
        if isinstance(raw, Mapping) and "results" in raw and raw["results"] is not None:
            out["results"] = raw["results"]
        return out

    @staticmethod
    def write_body(docs: list[dict], condition: Mapping | None) -> dict:
        body: dict = {"documents": docs}
        if condition is not None:
            if not isinstance(condition, Mapping):
                raise KoshaConfigError("condition must be a mapping")
            body["condition"] = dict(condition)
        return body

    @staticmethod
    def delete_body(
        ids: Any = None,
        *,
        condition: Mapping | None = None,
        versions: Mapping | None = None,
        items: Sequence[Mapping] | None = None,
    ) -> dict:
        if items is not None:
            if ids is not None or versions is not None:
                raise KoshaConfigError("pass either items= or ids=/versions=, not both")
            if condition is None or not isinstance(condition, Mapping):
                raise KoshaConfigError("delete(items=...) requires condition=")
            encoded_items: list[dict] = []
            for item in items:
                if not isinstance(item, Mapping):
                    raise KoshaConfigError("each delete item must be a mapping with 'id' and 'version'")
                entry = dict(item)
                entry["id"] = D.doc_id({"id": entry.get("id")})
                encoded_items.append(entry)
            if not encoded_items:
                raise KoshaConfigError("pass at least one delete item")
            return {"items": encoded_items, "condition": dict(condition)}
        if ids is None:
            raise KoshaConfigError("pass ids or items")
        encoded_ids = _Plan.ids(ids)
        if condition is not None or versions is not None:
            if condition is None or not isinstance(condition, Mapping):
                raise KoshaConfigError("delete(versions=...) requires condition=")
            if versions is None or not isinstance(versions, Mapping):
                raise KoshaConfigError("conditional delete with ids requires versions=")
            return {
                "ids": encoded_ids,
                "versions": {D.doc_id({"id": k}): v for k, v in versions.items()},
                "condition": dict(condition),
            }
        return {"filter": {"terms": {"id": encoded_ids}}}

    @staticmethod
    def get_body(doc_id: str, select: Any, consistency: str | None) -> dict:
        body: dict = {
            "query_text": "",
            "filter": {"match_all": {}},
            "max_results": 1,
            "sort": [{"_id": {"order": "desc"}}],
            "search_after": [doc_id + "\x00"],
        }
        if select is not None:
            body["source_includes"] = list({*_str_list("select", select), "id"})
        if _check_consistency(consistency) is not None:
            body["consistency"] = consistency
        return body

    @staticmethod
    def get_result(raw: Mapping, doc_id: str) -> dict | None:
        for hit in raw.get("results") or []:
            if hit.get("doc_id") == doc_id:
                return D.decode_hit(hit)["document"]
        return None

    @staticmethod
    def ids(ids: Any) -> list[str]:
        if isinstance(ids, (str, int)):
            ids = [ids]
        out = [D.doc_id({"id": i}) for i in ids]
        if not out:
            raise KoshaConfigError("pass at least one id")
        return out

    @staticmethod
    def count_body(filter: Any, text: str, exact: bool, consistency: str | None) -> dict:
        body = search_body(text, filter=filter, limit=0, consistency=consistency)
        body["exact_total_hits"] = bool(exact)
        return body

    @staticmethod
    def count_result(raw: Mapping) -> dict:
        r = D.decode_search(raw)
        return {"count": r["total"], "exact": r["total_exact"], "diagnostics": r["diagnostics"]}

    @staticmethod
    def aggregate_body(aggs: Any, filter: Any, text: str, consistency: str | None) -> dict:
        if not isinstance(aggs, Mapping) or not aggs:
            raise KoshaConfigError("aggregate needs a dict of named aggregations")
        body = search_body(text, filter=filter, limit=0, consistency=consistency)
        body["aggs"] = dict(aggs)
        return body

    def semantic_body(self, field: str, *, text, vector, k, num_candidates, filter, select, rerank, consistency) -> dict:
        body = search_body("", select=select, limit=k, rerank=rerank, consistency=consistency)
        body.pop("filter", None)
        body["knn"] = knn_clause(field, text=text, vector=vector, k=k, num_candidates=num_candidates, filter=filter)
        body["mode"] = "semantic"
        return body

    def hybrid_body(self, text: str, field: str, *, vector, semantic_text, k, limit, filter, select, rerank, rank_constant, consistency) -> dict:
        if not isinstance(text, str) or not text:
            raise KoshaConfigError("hybrid search needs the lexical text")
        body = search_body(text, filter=filter, select=select, limit=limit, rerank=rerank, consistency=consistency)
        if vector is None and semantic_text is None:
            semantic_text = text
        body["knn"] = knn_clause(field, text=semantic_text, vector=vector, k=k, num_candidates=None, filter=filter)
        body["mode"] = "hybrid"
        if rank_constant is not None:
            body["rank"] = {"rrf": {"rank_constant": _positive("rank_constant", rank_constant)}}
        return body

    @staticmethod
    def paged_body(text: str, kwargs: dict) -> dict:
        for bad in ("offset", "rerank", "highlight"):
            if kwargs.get(bad):
                raise KoshaConfigError(f"iterate() pages with a cursor; {bad}= is not supported (use search())")
        return search_body(text, **kwargs)

    @staticmethod
    def branch_name(name: Any) -> str:
        return validate_namespace_name(name)


class _NamespaceCommon:
    __slots__ = ("_t", "_p")

    def __init__(self, transport: Any, name: str, *, types: Mapping[str, str] | None = None, consistency: str | None = None) -> None:
        object.__setattr__(self, "_t", transport)
        object.__setattr__(self, "_p", _Plan(name, types, consistency))

    def __setattr__(self, key: str, value: Any) -> None:
        raise AttributeError("Namespace handles are immutable; use with_options()")

    @property
    def name(self) -> str:
        return self._p.name

    @property
    def types(self) -> dict[str, str]:
        return dict(self._p.types)

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.name!r})"


class Namespace(_NamespaceCommon):
    """Immutable, thread-safe handle on one namespace. Creating one sends nothing."""

    __slots__ = ()

    def with_options(self, *, types: Mapping[str, str] | None = None, consistency: str | None = None) -> Namespace:
        merged = {**self._p.types, **D.normalize_types(types)}
        return Namespace(self._t, self.name, types=merged, consistency=consistency or self._p.consistency)

    @property
    def native(self) -> native.Namespace:
        """The wire-level handle (field arrays, raw request/response bodies)."""
        return native.Namespace(self._t, self.name, consistency=self._p.consistency)

    def _post(self, action: str, body: Any) -> Any:
        return self._t.request("POST", self._p.path(action), body)

    # Setup -----------------------------------------------------------------
    def create(self, schema: Mapping | None = None, *, exist_ok: bool = True) -> dict:
        """Create the namespace; with ``exist_ok`` an existing one is not an error."""
        body: dict = {"namespace": self.name}
        if schema is not None:
            body["schema"] = dict(schema)
        try:
            return self._t.request("POST", "v1/namespaces", body)
        except KoshaRequestError as e:
            if exist_ok and e.status_code == 409 and e.code in (None, "already_exists"):
                return {"namespace": self.name, "created": False}
            raise

    def get_schema(self) -> dict:
        return self._t.request("GET", self._p.path("schema"))

    def put_schema(self, schema: Mapping) -> dict:
        """Declare field types / embedding configuration; repeatable."""
        return self._post("schema", dict(schema))

    def set_shards(self, shards: int) -> dict:
        """Set the shard count (1..=256) on an empty namespace before its first write."""
        return self._post("shards", {"shards": native.validate_shard_count(shards)})

    def drop(self) -> dict:
        return self._t.request("DELETE", self._p.path())

    # Writes ----------------------------------------------------------------
    def upsert(self, documents: Any, *, condition: Mapping | None = None) -> dict:
        """Write whole documents: each replaces any stored document with its id."""
        docs = self._p.encode(documents)
        return _Plan.write_result(self._post("documents", _Plan.write_body(docs, condition)), len(docs))

    def update(self, documents: Any, *, condition: Mapping | None = None) -> dict:
        """Merge the given fields into stored documents (fields not given are kept)."""
        docs = self._p.encode(documents, partial=True)
        return _Plan.write_result(self._post("replace", _Plan.write_body(docs, condition)), len(docs))

    def bulk_upsert(self, documents: Iterable[Mapping], *, max_docs_per_batch: int = 500, max_bytes_per_batch: int = 8 * 1024 * 1024, concurrency: int = 2, on_error: str = "stop") -> dict:
        """Upsert any number of documents in byte/count-capped batches (same model as upsert)."""
        encoded = (D.encode_document(d, self._p.types) for d in documents)
        return native.bulk_index(self._t, self.name, encoded, max_docs_per_batch=max_docs_per_batch, max_bytes_per_batch=max_bytes_per_batch, concurrency=concurrency, on_error=on_error)

    def delete(
        self,
        ids: Any = None,
        *,
        condition: Mapping | None = None,
        versions: Mapping | None = None,
        items: Sequence[Mapping] | None = None,
    ) -> dict:
        """Delete documents by id, optionally version-checked via ``condition`` + ``versions`` or ``items``."""
        return self._post("delete", _Plan.delete_body(ids, condition=condition, versions=versions, items=items))

    def delete_where(self, filter: Any) -> dict:
        if not filter:
            raise KoshaConfigError("delete_where needs a filter (use F.match_all() deliberately via native)")
        return self._post("delete", {"filter": F.normalize(filter)})

    def flush(self) -> dict:
        """Persist buffered writes now. Never needed for reads (strong consistency is the default)."""
        return self._post("flush", {})

    # Reads -----------------------------------------------------------------
    def get(self, id: Any, *, select: Any = None, consistency: str | None = None) -> dict | None:
        """The stored document, or ``None`` if there is none with this id."""
        doc_id = D.doc_id({"id": id})
        raw = self._post("search", self._p.body(_Plan.get_body(doc_id, select, consistency)))
        return _Plan.get_result(raw, doc_id)

    def exists(self, ids: Any) -> dict:
        return self._post("exists", {"ids": _Plan.ids(ids)})

    def search(self, text: str = "", **options: Any) -> dict:
        """Lexical (BM25) search; needs no embeddings. See SDK.md for the options."""
        return D.decode_search(self._post("search", self._p.body(search_body(text, **options))))

    def semantic_search(self, field: str, *, text: str | None = None, vector: Any = None, k: int = 10, num_candidates: int | None = None, filter: Any = None, select: Any = None, rerank: Any = None, consistency: str | None = None) -> dict:
        body = self._p.semantic_body(field, text=text, vector=vector, k=k, num_candidates=num_candidates, filter=filter, select=select, rerank=rerank, consistency=consistency)
        return D.decode_search(self._post("search", self._p.body(body)))

    def hybrid_search(self, text: str, field: str, *, vector: Any = None, semantic_text: str | None = None, k: int = 50, limit: int = 10, filter: Any = None, select: Any = None, rerank: Any = None, rank_constant: int | None = None, consistency: str | None = None) -> dict:
        body = self._p.hybrid_body(text, field, vector=vector, semantic_text=semantic_text, k=k, limit=limit, filter=filter, select=select, rerank=rerank, rank_constant=rank_constant, consistency=consistency)
        return D.decode_search(self._post("search", self._p.body(body)))

    def count(self, filter: Any = None, *, text: str = "", exact: bool = True, consistency: str | None = None) -> dict:
        """``{"count", "exact"}``; ``exact=False`` may stop at the server's cap (a lower bound)."""
        return _Plan.count_result(self._post("search", self._p.body(_Plan.count_body(filter, text, exact, consistency))))

    def aggregate(self, aggs: Mapping, *, filter: Any = None, text: str = "", consistency: str | None = None) -> dict:
        return D.decode_search(self._post("search", self._p.body(_Plan.aggregate_body(aggs, filter, text, consistency))))

    def iterate(self, text: str = "", *, page_size: int = 500, **options: Any) -> Iterator[dict]:
        """Every matching hit, page by page with a stable cursor (not a snapshot)."""
        body = self._p.body(_Plan.paged_body(text, {**options, "limit": _positive("page_size", page_size)}))
        for raw in native.search_all(self._t, self.name, body, page_size=page_size):
            yield D.decode_hit(raw)

    def search_many(self, queries: Sequence[Any], *, concurrency: int = 4) -> list[dict]:
        """Run independent searches with bounded client-side concurrency.

        Not a server batch: each query is its own request. Results are in
        input order, ``{"index", "ok", "result"|"error"}``; one failure does
        not fail the others.
        """
        limit = _many_concurrency(concurrency)
        prepared = [_query_kwargs(q) for q in queries]

        def run(i: int) -> dict:
            text, kw = prepared[i]
            try:
                return _outcome(i, self.search(text, **kw))
            except (KoshaRequestError, KoshaConfigError) as e:
                return _outcome(i, error=e)

        if not prepared:
            return []
        with ThreadPoolExecutor(max_workers=min(limit, len(prepared))) as pool:
            return list(pool.map(run, range(len(prepared))))

    def stats(self) -> dict:
        return self._t.request("GET", self._p.path("stats"))

    # Branches --------------------------------------------------------------
    def create_branch(self, name: str) -> Namespace:
        """Copy-on-write branch of this namespace; returns its handle.

        Sharded namespaces cannot be branched: the server's error is raised as is.
        """
        self._post("branch", {"name": _Plan.branch_name(name)})
        return Namespace(self._t, name, types=self._p.types, consistency=self._p.consistency)

    def list_branches(self) -> list[dict]:
        raw = self._t.request("GET", self._p.path("branches"))
        return list(raw.get("branches") or []) if isinstance(raw, Mapping) else []

    def delete_branch(self) -> dict:
        """Delete this namespace, which must be a branch."""
        return self._t.request("DELETE", self._p.path("branch"))


class AsyncNamespace(_NamespaceCommon):
    """Async twin of ``Namespace``: same arguments, same results, awaitable."""

    __slots__ = ()

    def with_options(self, *, types: Mapping[str, str] | None = None, consistency: str | None = None) -> AsyncNamespace:
        merged = {**self._p.types, **D.normalize_types(types)}
        return AsyncNamespace(self._t, self.name, types=merged, consistency=consistency or self._p.consistency)

    @property
    def native(self) -> Any:
        from .async_client import AsyncNamespace as WireNamespace

        return WireNamespace(self._t, self.name, consistency=self._p.consistency)

    async def _post(self, action: str, body: Any) -> Any:
        return await self._t.request("POST", self._p.path(action), body)

    async def create(self, schema: Mapping | None = None, *, exist_ok: bool = True) -> dict:
        body: dict = {"namespace": self.name}
        if schema is not None:
            body["schema"] = dict(schema)
        try:
            return await self._t.request("POST", "v1/namespaces", body)
        except KoshaRequestError as e:
            if exist_ok and e.status_code == 409 and e.code in (None, "already_exists"):
                return {"namespace": self.name, "created": False}
            raise

    async def get_schema(self) -> dict:
        return await self._t.request("GET", self._p.path("schema"))

    async def put_schema(self, schema: Mapping) -> dict:
        return await self._post("schema", dict(schema))

    async def set_shards(self, shards: int) -> dict:
        """Set the shard count (1..=256) on an empty namespace before its first write."""
        return await self._post("shards", {"shards": native.validate_shard_count(shards)})

    async def drop(self) -> dict:
        return await self._t.request("DELETE", self._p.path())

    async def upsert(self, documents: Any, *, condition: Mapping | None = None) -> dict:
        docs = self._p.encode(documents)
        return _Plan.write_result(await self._post("documents", _Plan.write_body(docs, condition)), len(docs))

    async def update(self, documents: Any, *, condition: Mapping | None = None) -> dict:
        docs = self._p.encode(documents, partial=True)
        return _Plan.write_result(await self._post("replace", _Plan.write_body(docs, condition)), len(docs))

    async def bulk_upsert(self, documents: Iterable[Mapping] | AsyncIterable[Mapping], *, max_docs_per_batch: int = 500, max_bytes_per_batch: int = 8 * 1024 * 1024, concurrency: int = 2, on_error: str = "stop") -> dict:
        types = self._p.types

        async def encoded() -> AsyncIterator[dict]:
            if hasattr(documents, "__aiter__"):
                async for d in documents:  # type: ignore[union-attr]
                    yield D.encode_document(d, types)
            else:
                for d in documents:  # type: ignore[union-attr]
                    yield D.encode_document(d, types)

        return await native.async_bulk_index(self._t, self.name, encoded(), max_docs_per_batch=max_docs_per_batch, max_bytes_per_batch=max_bytes_per_batch, concurrency=concurrency, on_error=on_error)

    async def delete(
        self,
        ids: Any = None,
        *,
        condition: Mapping | None = None,
        versions: Mapping | None = None,
        items: Sequence[Mapping] | None = None,
    ) -> dict:
        return await self._post("delete", _Plan.delete_body(ids, condition=condition, versions=versions, items=items))

    async def delete_where(self, filter: Any) -> dict:
        if not filter:
            raise KoshaConfigError("delete_where needs a filter")
        return await self._post("delete", {"filter": F.normalize(filter)})

    async def flush(self) -> dict:
        return await self._post("flush", {})

    async def get(self, id: Any, *, select: Any = None, consistency: str | None = None) -> dict | None:
        doc_id = D.doc_id({"id": id})
        raw = await self._post("search", self._p.body(_Plan.get_body(doc_id, select, consistency)))
        return _Plan.get_result(raw, doc_id)

    async def exists(self, ids: Any) -> dict:
        return await self._post("exists", {"ids": _Plan.ids(ids)})

    async def search(self, text: str = "", **options: Any) -> dict:
        return D.decode_search(await self._post("search", self._p.body(search_body(text, **options))))

    async def semantic_search(self, field: str, *, text: str | None = None, vector: Any = None, k: int = 10, num_candidates: int | None = None, filter: Any = None, select: Any = None, rerank: Any = None, consistency: str | None = None) -> dict:
        body = self._p.semantic_body(field, text=text, vector=vector, k=k, num_candidates=num_candidates, filter=filter, select=select, rerank=rerank, consistency=consistency)
        return D.decode_search(await self._post("search", self._p.body(body)))

    async def hybrid_search(self, text: str, field: str, *, vector: Any = None, semantic_text: str | None = None, k: int = 50, limit: int = 10, filter: Any = None, select: Any = None, rerank: Any = None, rank_constant: int | None = None, consistency: str | None = None) -> dict:
        body = self._p.hybrid_body(text, field, vector=vector, semantic_text=semantic_text, k=k, limit=limit, filter=filter, select=select, rerank=rerank, rank_constant=rank_constant, consistency=consistency)
        return D.decode_search(await self._post("search", self._p.body(body)))

    async def count(self, filter: Any = None, *, text: str = "", exact: bool = True, consistency: str | None = None) -> dict:
        return _Plan.count_result(await self._post("search", self._p.body(_Plan.count_body(filter, text, exact, consistency))))

    async def aggregate(self, aggs: Mapping, *, filter: Any = None, text: str = "", consistency: str | None = None) -> dict:
        return D.decode_search(await self._post("search", self._p.body(_Plan.aggregate_body(aggs, filter, text, consistency))))

    async def iterate(self, text: str = "", *, page_size: int = 500, **options: Any) -> AsyncIterator[dict]:
        body = self._p.body(_Plan.paged_body(text, {**options, "limit": _positive("page_size", page_size)}))
        async for raw in native.async_search_all(self._t, self.name, body, page_size=page_size):
            yield D.decode_hit(raw)

    async def search_many(self, queries: Sequence[Any], *, concurrency: int = 4) -> list[dict]:
        """Bounded concurrent searches; input order; per-query errors. Cancelling cancels all."""
        sem = asyncio.Semaphore(_many_concurrency(concurrency))
        prepared = [_query_kwargs(q) for q in queries]

        async def run(i: int) -> dict:
            text, kw = prepared[i]
            async with sem:
                try:
                    return _outcome(i, await self.search(text, **kw))
                except (KoshaRequestError, KoshaConfigError) as e:
                    return _outcome(i, error=e)

        return list(await asyncio.gather(*(run(i) for i in range(len(prepared)))))

    async def stats(self) -> dict:
        return await self._t.request("GET", self._p.path("stats"))

    async def create_branch(self, name: str) -> AsyncNamespace:
        await self._post("branch", {"name": _Plan.branch_name(name)})
        return AsyncNamespace(self._t, name, types=self._p.types, consistency=self._p.consistency)

    async def list_branches(self) -> list[dict]:
        raw = await self._t.request("GET", self._p.path("branches"))
        return list(raw.get("branches") or []) if isinstance(raw, Mapping) else []

    async def delete_branch(self) -> dict:
        return await self._t.request("DELETE", self._p.path("branch"))


def _transport_kwargs(timeout: float, max_retries: int, headers: Mapping[str, str] | None, retry_budget: float | None) -> dict:
    if not isinstance(timeout, (int, float)) or isinstance(timeout, bool) or timeout <= 0:
        raise KoshaConfigError("timeout must be a positive number of seconds")
    _positive("max_retries", max_retries, zero=True)
    return {
        "timeout": timeout,
        "max_retries": max_retries,
        "retry_on_timeout": True,
        "retry_non_idempotent": False,
        "base_delay_ms": DEFAULT_BASE_DELAY_MS,
        "max_delay_ms": DEFAULT_MAX_DELAY_MS,
        "max_retry_after_ms": DEFAULT_MAX_RETRY_AFTER_MS,
        "total_budget_ms": DEFAULT_TOTAL_BUDGET_MS,
        "headers": dict(headers) if headers else None,
        "retry_budget": retry_budget,
    }


def _resolve(host: str | None, api_key: str | None) -> tuple[str, str | None]:
    if host is not None and (not isinstance(host, str) or not host.startswith(("http://", "https://"))):
        raise KoshaConfigError(f"host must be an http(s) URL, got {host!r}")
    try:
        return resolve_connection_config(base_url=host, api_key=api_key)
    except ValueError as e:
        raise KoshaConfigError(str(e)) from e


class Kosha:
    """Synchronous native client.

    ``host`` falls back to ``KOSHA_HOST`` then ``http://localhost:8080``;
    ``api_key`` falls back to ``KOSHA_API_KEY``. Unknown options are a
    ``TypeError``; invalid values a ``KoshaConfigError``.
    """

    def __init__(self, host: str | None = None, *, api_key: str | None = None, timeout: float = 60, max_retries: int = 3, consistency: str | None = None, headers: Mapping[str, str] | None = None, retry_budget: float | None = None) -> None:
        self._consistency = _check_consistency(consistency)
        url, key = _resolve(host, api_key)
        self.host = url
        self._t = Transport(base_url=url, api_key=key, **_transport_kwargs(timeout, max_retries, headers, retry_budget))

    def __enter__(self) -> Kosha:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def close(self) -> None:
        close = getattr(self._t, "close", None)
        if close is not None:
            close()

    def namespace(self, name: str, *, types: Mapping[str, str] | None = None, consistency: str | None = None) -> Namespace:
        """An immutable handle on ``name``; sends nothing."""
        return Namespace(self._t, name, types=types, consistency=_check_consistency(consistency) or self._consistency)

    def set_shards(self, name: str, shards: int) -> dict:
        """Set the shard count (1..=256) on an empty namespace before its first write."""
        return self.namespace(name).set_shards(shards)

    def list_namespaces(self, *, details: bool = False) -> list:
        """Namespace names; with ``details=True`` one dict per namespace:
        ``{"name", "documents", "segments", "manifest_version"}``."""
        raw = self._t.request("GET", "v1/namespaces")
        return _namespace_details(raw) if details else _namespace_names(raw)

    def whoami(self) -> dict:
        """The tenant, key (masked), scopes, plan and account state this client
        authenticates as: the quickest check that a key and host are right."""
        return self._t.request("GET", "v1/whoami")

    def list_embedding_models(self) -> list[dict]:
        """The embedding models a schema's ``embedding`` may name here:
        ``{"model", "provider", "dims", "distance_metric"}`` (``model: "*"``
        means the provider takes any model id)."""
        return list(self._t.request("GET", "v1/embedding-models").get("models") or [])

    def put_synonym_set(self, name: str, rules: Sequence[str]) -> dict:
        """Create or replace a tenant-scoped Solr-format synonym set (#947)."""
        encoded = urllib.parse.quote(name, safe="")
        return self._t.request("PUT", f"v1/synonyms/{encoded}", {"rules": list(rules)})

    def get_synonym_set(self, name: str) -> dict:
        """Fetch one tenant synonym set's rules and metadata (#947)."""
        encoded = urllib.parse.quote(name, safe="")
        return self._t.request("GET", f"v1/synonyms/{encoded}")

    def list_synonym_sets(
        self,
        *,
        limit: int | None = None,
        after: str | None = None,
        prefix: str | None = None,
    ) -> dict:
        """List the tenant's synonym sets with cursor pagination (#947)."""
        params: dict[str, Any] = {}
        if limit is not None:
            params["limit"] = _positive("limit", limit)
        if after is not None:
            params["after"] = after
        if prefix is not None:
            params["prefix"] = prefix
        qs = f"?{urllib.parse.urlencode(params)}" if params else ""
        return self._t.request("GET", f"v1/synonyms{qs}")

    def delete_synonym_set(self, name: str) -> dict:
        """Delete a tenant synonym set (409 Conflict if referenced by a schema, #947)."""
        encoded = urllib.parse.quote(name, safe="")
        return self._t.request("DELETE", f"v1/synonyms/{encoded}")

    def ping(self) -> bool:
        try:
            self._t.request("GET", "v1/healthz")
            return True
        except KoshaRequestError:
            return False

    def request(self, method: str, path: str, body: Any = None) -> Any:
        """Escape hatch: any native route, raw JSON in and out, same retries and errors."""
        return self._t.request(method, path.lstrip("/"), body)


class AsyncKosha:
    """Asynchronous native client; ``async with AsyncKosha() as kosha: ...``."""

    def __init__(self, host: str | None = None, *, api_key: str | None = None, timeout: float = 60, max_retries: int = 3, consistency: str | None = None, headers: Mapping[str, str] | None = None, retry_budget: float | None = None, max_connections: int = 10) -> None:
        self._consistency = _check_consistency(consistency)
        url, key = _resolve(host, api_key)
        self.host = url
        self._t = AsyncTransport(base_url=url, api_key=key, max_connections=_positive("max_connections", max_connections), **_transport_kwargs(timeout, max_retries, headers, retry_budget))

    async def __aenter__(self) -> AsyncKosha:
        if getattr(self._t, "is_closed", False):
            raise RuntimeError("AsyncKosha is closed")
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._t.aclose()

    def namespace(self, name: str, *, types: Mapping[str, str] | None = None, consistency: str | None = None) -> AsyncNamespace:
        return AsyncNamespace(self._t, name, types=types, consistency=_check_consistency(consistency) or self._consistency)

    async def set_shards(self, name: str, shards: int) -> dict:
        """Set the shard count (1..=256) on an empty namespace before its first write."""
        return await self.namespace(name).set_shards(shards)

    async def list_namespaces(self, *, details: bool = False) -> list:
        raw = await self._t.request("GET", "v1/namespaces")
        return _namespace_details(raw) if details else _namespace_names(raw)

    async def whoami(self) -> dict:
        return await self._t.request("GET", "v1/whoami")

    async def list_embedding_models(self) -> list[dict]:
        return list((await self._t.request("GET", "v1/embedding-models")).get("models") or [])

    async def put_synonym_set(self, name: str, rules: Sequence[str]) -> dict:
        """Create or replace a tenant-scoped Solr-format synonym set (#947)."""
        encoded = urllib.parse.quote(name, safe="")
        return await self._t.request("PUT", f"v1/synonyms/{encoded}", {"rules": list(rules)})

    async def get_synonym_set(self, name: str) -> dict:
        """Fetch one tenant synonym set's rules and metadata (#947)."""
        encoded = urllib.parse.quote(name, safe="")
        return await self._t.request("GET", f"v1/synonyms/{encoded}")

    async def list_synonym_sets(
        self,
        *,
        limit: int | None = None,
        after: str | None = None,
        prefix: str | None = None,
    ) -> dict:
        """List the tenant's synonym sets with cursor pagination (#947)."""
        params: dict[str, Any] = {}
        if limit is not None:
            params["limit"] = _positive("limit", limit)
        if after is not None:
            params["after"] = after
        if prefix is not None:
            params["prefix"] = prefix
        qs = f"?{urllib.parse.urlencode(params)}" if params else ""
        return await self._t.request("GET", f"v1/synonyms{qs}")

    async def delete_synonym_set(self, name: str) -> dict:
        """Delete a tenant synonym set (409 Conflict if referenced by a schema, #947)."""
        encoded = urllib.parse.quote(name, safe="")
        return await self._t.request("DELETE", f"v1/synonyms/{encoded}")

    async def ping(self) -> bool:
        try:
            await self._t.request("GET", "v1/healthz")
            return True
        except KoshaRequestError:
            return False

    async def request(self, method: str, path: str, body: Any = None) -> Any:
        return await self._t.request(method, path.lstrip("/"), body)


def _namespace_names(raw: Any) -> list[str]:
    items = raw.get("namespaces") if isinstance(raw, Mapping) else raw
    out = []
    for item in items or []:
        out.append(str(item.get("id") or item.get("namespace") or item.get("name")) if isinstance(item, Mapping) else str(item))
    return out


def _namespace_details(raw: Any) -> list[dict]:
    items = raw.get("namespaces") if isinstance(raw, Mapping) else raw
    out = []
    for item in items or []:
        if not isinstance(item, Mapping):
            item = {"name": item}
        out.append({
            "name": str(item.get("name")),
            "documents": item.get("documents"),
            "segments": item.get("segments"),
            "manifest_version": item.get("manifest_version"),
        })
    return out
