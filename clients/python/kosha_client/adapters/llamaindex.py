"""LlamaIndex retriever and vector store adapters layered over ``kosha_client``.

Works both with ``llama-index-core`` installed (returning native ``TextNode``,
``NodeWithScore``, and ``VectorStoreQueryResult`` instances) and in
zero-dependency environments via compatible dataclasses. Strictly layered over
``Namespace`` / ``AsyncNamespace`` with zero duplicated HTTP or wire logic.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from .. import filters as F
from ..native import KoshaConfigError
from ..sdk import AsyncNamespace, Namespace

try:  # Optional dependency: pip install 'kosha-client[llamaindex]'
    from llama_index.core.retrievers import BaseRetriever as _LIBaseRetriever
    from llama_index.core.schema import NodeWithScore as _LINodeWithScore
    from llama_index.core.schema import QueryBundle as _LIQueryBundle
    from llama_index.core.schema import TextNode as _LITextNode
    from llama_index.core.vector_stores.types import VectorStoreQueryResult as _LIQueryResult

    HAS_LLAMAINDEX = True
except ImportError:  # pragma: no cover
    _LIBaseRetriever = object  # type: ignore[assignment,misc]
    _LINodeWithScore = None  # type: ignore[assignment]
    _LIQueryBundle = None  # type: ignore[assignment]
    _LITextNode = None  # type: ignore[assignment]
    _LIQueryResult = None  # type: ignore[assignment]
    HAS_LLAMAINDEX = False


@dataclass
class KoshaTextNode:
    """Lightweight LlamaIndex-compatible TextNode fallback."""

    text: str
    id_: str = field(default_factory=lambda: uuid.uuid4().hex)
    metadata: dict[str, Any] = field(default_factory=dict)
    embedding: list[float] | None = None

    def get_content(self) -> str:
        return self.text


@dataclass
class KoshaNodeWithScore:
    """Lightweight LlamaIndex-compatible NodeWithScore fallback."""

    node: Any
    score: float | None = None


@dataclass
class KoshaVectorStoreQueryResult:
    """Lightweight LlamaIndex-compatible VectorStoreQueryResult fallback."""

    nodes: list[Any] | None = None
    similarities: list[float] | None = None
    ids: list[str] | None = None


def _make_node(doc_id: str, text: str, metadata: dict[str, Any]) -> Any:
    if _LITextNode is not None:
        return _LITextNode(id_=doc_id, text=text, metadata=metadata)
    return KoshaTextNode(id_=doc_id, text=text, metadata=metadata)


def _make_node_with_score(node: Any, score: float | None) -> Any:
    if _LINodeWithScore is not None:
        return _LINodeWithScore(node=node, score=score)
    return KoshaNodeWithScore(node=node, score=score)


def _make_query_result(nodes: list[Any], similarities: list[float], ids: list[str]) -> Any:
    if _LIQueryResult is not None:
        return _LIQueryResult(nodes=nodes, similarities=similarities, ids=ids)
    return KoshaVectorStoreQueryResult(nodes=nodes, similarities=similarities, ids=ids)


def _translate_metadata_filters(filters: Any) -> dict[str, Any] | None:
    """Translate LlamaIndex ``MetadataFilters`` (or a plain Kosha filter dict) into a Kosha filter."""
    if filters is None:
        return None
    if isinstance(filters, Mapping):
        return dict(filters)
    items = getattr(filters, "filters", None)
    if not items:
        return None
    clauses: list[dict[str, Any]] = []
    for item in items:
        if hasattr(item, "filters"):
            nested = _translate_metadata_filters(item)
            if nested:
                clauses.append(nested)
            continue
        key = getattr(item, "key", None)
        val = getattr(item, "value", None)
        op = str(getattr(item, "operator", "==")).lower()
        if "." in op:
            op = op.split(".")[-1]
        if op in ("==", "eq"):
            clauses.append(F.eq(key, val))
        elif op in ("!=", "ne"):
            clauses.append(F.not_(F.eq(key, val)))
        elif op in ("in",):
            clauses.append(F.any_of(key, list(val)))
        elif op in ("nin",):
            clauses.append(F.not_(F.any_of(key, list(val))))
        elif op in (">", "gt"):
            clauses.append(F.range_(key, gt=val))
        elif op in (">=", "gte"):
            clauses.append(F.range_(key, gte=val))
        elif op in ("<", "lt"):
            clauses.append(F.range_(key, lt=val))
        elif op in ("<=", "lte"):
            clauses.append(F.range_(key, lte=val))
        else:
            raise KoshaConfigError(f"unsupported LlamaIndex filter operator {op!r}")
    if not clauses:
        return None
    if len(clauses) == 1:
        return clauses[0]
    cond = str(getattr(filters, "condition", "and")).lower()
    if cond.endswith("or"):
        return F.either(*clauses)
    return F.all_of(*clauses)


def _hit_to_node_with_score(
    hit: Mapping[str, Any],
    content_field: str,
    diagnostics: Mapping[str, Any],
    include_diagnostics: bool,
) -> Any:
    doc = dict(hit.get("document") or {})
    raw_content = doc.pop(content_field, "")
    text = raw_content if isinstance(raw_content, str) else ("" if raw_content is None else str(raw_content))
    metadata: dict[str, Any] = {**doc}
    if hit.get("highlight") is not None:
        metadata["highlight"] = hit["highlight"]
    if hit.get("rank_details") is not None:
        metadata["rank_details"] = hit["rank_details"]
    if include_diagnostics:
        metadata["kosha_diagnostics"] = dict(diagnostics)
    node = _make_node(str(hit.get("id", "")), text, metadata)
    score = float(hit["score"]) if hit.get("score") is not None else None
    return _make_node_with_score(node, score)


def _extract_query_text(query_or_bundle: Any) -> tuple[str, list[float] | None]:
    if isinstance(query_or_bundle, str):
        return query_or_bundle, None
    query_str = getattr(query_or_bundle, "query_str", "")
    embedding = getattr(query_or_bundle, "embedding", None)
    return str(query_str), list(embedding) if embedding is not None else None


class KoshaLlamaIndexRetriever(_LIBaseRetriever):  # type: ignore[misc]
    """LlamaIndex retriever backed by a Kosha ``Namespace`` or ``AsyncNamespace``.

    Supports ``mode="bm25"``, ``"semantic"``, and ``"hybrid"`` (RRF), metadata
    filters, and full diagnostics passthrough (``last_diagnostics`` +
    ``node.metadata["kosha_diagnostics"]``).
    """

    def __init__(
        self,
        namespace: Namespace | AsyncNamespace,
        *,
        mode: str = "bm25",
        content_field: str = "text",
        vector_field: str | None = None,
        embed_model: Any = None,
        similarity_top_k: int = 5,
        hybrid_k: int = 50,
        rank_constant: int | None = None,
        filters: Any = None,
        operator: str | None = None,
        consistency: str | None = None,
        include_diagnostics: bool = True,
    ) -> None:
        if HAS_LLAMAINDEX:  # pragma: no cover
            super().__init__()
        if mode not in ("bm25", "semantic", "hybrid"):
            raise KoshaConfigError(f"mode must be 'bm25', 'semantic', or 'hybrid', got {mode!r}")
        if mode in ("semantic", "hybrid") and not vector_field:
            raise KoshaConfigError(f"KoshaLlamaIndexRetriever mode {mode!r} requires vector_field")
        self.namespace = namespace
        self.mode = mode
        self.content_field = content_field
        self.vector_field = vector_field
        self.embed_model = embed_model
        self.similarity_top_k = similarity_top_k
        self.hybrid_k = hybrid_k
        self.rank_constant = rank_constant
        self.filters = filters
        self.operator = operator
        self.consistency = consistency
        self.include_diagnostics = include_diagnostics
        self.last_diagnostics: dict[str, Any] = {}

    def _query_embedding(self, text: str, explicit: list[float] | None) -> list[float] | None:
        if explicit is not None:
            return explicit
        if self.embed_model is None:
            return None
        if hasattr(self.embed_model, "get_query_embedding"):
            return list(self.embed_model.get_query_embedding(text))
        if callable(self.embed_model):
            return list(self.embed_model(text))
        raise KoshaConfigError("embed_model must expose get_query_embedding(text) or be callable")

    def _retrieve(self, query_bundle: Any) -> list[Any]:
        if isinstance(self.namespace, AsyncNamespace):
            raise KoshaConfigError("Use aretrieve() with an AsyncNamespace")
        query_str, explicit_vec = _extract_query_text(query_bundle)
        eff_filter = _translate_metadata_filters(self.filters)
        if self.mode == "bm25":
            kwargs: dict[str, Any] = {"limit": self.similarity_top_k}
            if eff_filter is not None:
                kwargs["filter"] = eff_filter
            if self.operator is not None:
                kwargs["operator"] = self.operator
            if self.consistency is not None:
                kwargs["consistency"] = self.consistency
            res = self.namespace.search(query_str, **kwargs)
        elif self.mode == "semantic":
            vec = self._query_embedding(query_str, explicit_vec)
            res = self.namespace.semantic_search(
                self.vector_field or "",
                text=None if vec is not None else query_str,
                vector=vec,
                k=self.similarity_top_k,
                filter=eff_filter,
                consistency=self.consistency,
            )
        else:
            vec = self._query_embedding(query_str, explicit_vec)
            res = self.namespace.hybrid_search(
                query_str,
                self.vector_field or "",
                vector=vec,
                k=self.hybrid_k,
                limit=self.similarity_top_k,
                filter=eff_filter,
                rank_constant=self.rank_constant,
                consistency=self.consistency,
            )
        self.last_diagnostics = dict(res.get("diagnostics") or {})
        return [
            _hit_to_node_with_score(h, self.content_field, self.last_diagnostics, self.include_diagnostics)
            for h in res.get("hits") or []
        ]

    async def _aretrieve(self, query_bundle: Any) -> list[Any]:
        if not isinstance(self.namespace, AsyncNamespace):
            return self._retrieve(query_bundle)
        query_str, explicit_vec = _extract_query_text(query_bundle)
        eff_filter = _translate_metadata_filters(self.filters)
        if self.mode == "bm25":
            kwargs: dict[str, Any] = {"limit": self.similarity_top_k}
            if eff_filter is not None:
                kwargs["filter"] = eff_filter
            if self.operator is not None:
                kwargs["operator"] = self.operator
            if self.consistency is not None:
                kwargs["consistency"] = self.consistency
            res = await self.namespace.search(query_str, **kwargs)
        elif self.mode == "semantic":
            vec = self._query_embedding(query_str, explicit_vec)
            res = await self.namespace.semantic_search(
                self.vector_field or "",
                text=None if vec is not None else query_str,
                vector=vec,
                k=self.similarity_top_k,
                filter=eff_filter,
                consistency=self.consistency,
            )
        else:
            vec = self._query_embedding(query_str, explicit_vec)
            res = await self.namespace.hybrid_search(
                query_str,
                self.vector_field or "",
                vector=vec,
                k=self.hybrid_k,
                limit=self.similarity_top_k,
                filter=eff_filter,
                rank_constant=self.rank_constant,
                consistency=self.consistency,
            )
        self.last_diagnostics = dict(res.get("diagnostics") or {})
        return [
            _hit_to_node_with_score(h, self.content_field, self.last_diagnostics, self.include_diagnostics)
            for h in res.get("hits") or []
        ]

    if not HAS_LLAMAINDEX:

        def retrieve(self, query_or_bundle: Any) -> list[Any]:
            return self._retrieve(query_or_bundle)

        async def aretrieve(self, query_or_bundle: Any) -> list[Any]:
            return await self._aretrieve(query_or_bundle)


class KoshaLlamaIndexVectorStore:
    """LlamaIndex-compatible VectorStore backed by a Kosha ``Namespace`` / ``AsyncNamespace``.

    Handles LlamaIndex ``VectorStoreQuery`` modes: dense kNN (``default``),
    lexical BM25 (``sparse`` / ``text_search``), and hybrid RRF (``hybrid``).
    """

    stores_text: bool = True
    is_embedding_query: bool = True

    def __init__(
        self,
        namespace: Namespace | AsyncNamespace,
        *,
        vector_field: str = "embedding",
        content_field: str = "text",
        consistency: str | None = None,
        include_diagnostics: bool = True,
    ) -> None:
        self.namespace = namespace
        self.vector_field = vector_field
        self.content_field = content_field
        self.consistency = consistency
        self.include_diagnostics = include_diagnostics
        self.last_diagnostics: dict[str, Any] = {}

    def _encode_nodes(self, nodes: Sequence[Any]) -> tuple[list[dict[str, Any]], list[str], bool]:
        docs: list[dict[str, Any]] = []
        ids: list[str] = []
        has_vectors = False
        for node in nodes:
            node_id = str(getattr(node, "node_id", None) or getattr(node, "id_", None) or uuid.uuid4().hex)
            text = node.get_content() if hasattr(node, "get_content") else str(getattr(node, "text", ""))
            meta = dict(getattr(node, "metadata", {}) or {})
            emb = getattr(node, "embedding", None)
            if emb is not None:
                has_vectors = True
            row: dict[str, Any] = {
                **meta,
                "id": node_id,
                self.content_field: text,
                self.vector_field: list(emb) if emb is not None else text,
            }
            docs.append(row)
            ids.append(node_id)
        return docs, ids, has_vectors

    def add(self, nodes: Sequence[Any], **add_kwargs: Any) -> list[str]:
        if isinstance(self.namespace, AsyncNamespace):
            raise KoshaConfigError("Use async_add() with an AsyncNamespace")
        docs, ids, has_vectors = self._encode_nodes(nodes)
        if not docs:
            return []
        ns = self.namespace.with_options(types={self.vector_field: "vector"}) if has_vectors else self.namespace
        ns.upsert(docs)
        return ids

    async def async_add(self, nodes: Sequence[Any], **add_kwargs: Any) -> list[str]:
        if not isinstance(self.namespace, AsyncNamespace):
            return self.add(nodes, **add_kwargs)
        docs, ids, has_vectors = self._encode_nodes(nodes)
        if not docs:
            return []
        ns = self.namespace.with_options(types={self.vector_field: "vector"}) if has_vectors else self.namespace
        await ns.upsert(docs)
        return ids

    def delete(self, ref_doc_id: str, **delete_kwargs: Any) -> None:
        if isinstance(self.namespace, AsyncNamespace):
            raise KoshaConfigError("Use adelete() with an AsyncNamespace")
        self.namespace.delete([ref_doc_id])

    async def adelete(self, ref_doc_id: str, **delete_kwargs: Any) -> None:
        if not isinstance(self.namespace, AsyncNamespace):
            self.delete(ref_doc_id, **delete_kwargs)
            return
        await self.namespace.delete([ref_doc_id])

    def _query_mode(self, query: Any) -> str:
        raw = str(getattr(query, "mode", "default")).lower()
        if "." in raw:
            raw = raw.split(".")[-1]
        if raw in ("sparse", "text_search", "bm25"):
            return "bm25"
        if raw == "hybrid":
            return "hybrid"
        return "semantic"

    def _to_result(self, res: Mapping[str, Any]) -> Any:
        self.last_diagnostics = dict(res.get("diagnostics") or {})
        nodes: list[Any] = []
        similarities: list[float] = []
        ids: list[str] = []
        for h in res.get("hits") or []:
            nws = _hit_to_node_with_score(h, self.content_field, self.last_diagnostics, self.include_diagnostics)
            nodes.append(nws.node)
            similarities.append(float(nws.score or 0.0))
            ids.append(str(h.get("id", "")))
        return _make_query_result(nodes=nodes, similarities=similarities, ids=ids)

    def query(self, query: Any, **kwargs: Any) -> Any:
        if isinstance(self.namespace, AsyncNamespace):
            raise KoshaConfigError("Use aquery() with an AsyncNamespace")
        mode = self._query_mode(query)
        top_k = int(getattr(query, "similarity_top_k", 5) or 5)
        query_str = getattr(query, "query_str", None) or ""
        query_vec = getattr(query, "query_embedding", None)
        eff_filter = _translate_metadata_filters(getattr(query, "filters", None))
        if mode == "bm25":
            qkw: dict[str, Any] = {"limit": top_k}
            if eff_filter is not None:
                qkw["filter"] = eff_filter
            if self.consistency is not None:
                qkw["consistency"] = self.consistency
            res = self.namespace.search(query_str, **qkw)
        elif mode == "hybrid":
            res = self.namespace.hybrid_search(
                query_str,
                self.vector_field,
                vector=list(query_vec) if query_vec is not None else None,
                limit=top_k,
                filter=eff_filter,
                consistency=self.consistency,
            )
        else:
            res = self.namespace.semantic_search(
                self.vector_field,
                text=None if query_vec is not None else query_str,
                vector=list(query_vec) if query_vec is not None else None,
                k=top_k,
                filter=eff_filter,
                consistency=self.consistency,
            )
        return self._to_result(res)

    async def aquery(self, query: Any, **kwargs: Any) -> Any:
        if not isinstance(self.namespace, AsyncNamespace):
            return self.query(query, **kwargs)
        mode = self._query_mode(query)
        top_k = int(getattr(query, "similarity_top_k", 5) or 5)
        query_str = getattr(query, "query_str", None) or ""
        query_vec = getattr(query, "query_embedding", None)
        eff_filter = _translate_metadata_filters(getattr(query, "filters", None))
        if mode == "bm25":
            qkw: dict[str, Any] = {"limit": top_k}
            if eff_filter is not None:
                qkw["filter"] = eff_filter
            if self.consistency is not None:
                qkw["consistency"] = self.consistency
            res = await self.namespace.search(query_str, **qkw)
        elif mode == "hybrid":
            res = await self.namespace.hybrid_search(
                query_str,
                self.vector_field,
                vector=list(query_vec) if query_vec is not None else None,
                limit=top_k,
                filter=eff_filter,
                consistency=self.consistency,
            )
        else:
            res = await self.namespace.semantic_search(
                self.vector_field,
                text=None if query_vec is not None else query_str,
                vector=list(query_vec) if query_vec is not None else None,
                k=top_k,
                filter=eff_filter,
                consistency=self.consistency,
            )
        return self._to_result(res)
