"""LangChain retriever and vector store adapters layered over ``kosha_client``.

Works both with ``langchain-core`` installed (returning native
``langchain_core.documents.Document`` instances and integrating with LCEL
chains) and in zero-dependency environments using a compatible ``KoshaDocument``
dataclass. Every call goes exclusively through the public ``Namespace`` /
``AsyncNamespace`` SDK contract—no duplicated HTTP transport or wire encoding.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from .. import filters as F
from ..native import KoshaConfigError
from ..sdk import AsyncNamespace, Namespace

try:  # Optional dependency: pip install 'kosha-client[langchain]'
    from langchain_core.documents import Document as _LCDocument
    from langchain_core.retrievers import BaseRetriever as _LCBaseRetriever
    from langchain_core.vectorstores import VectorStore as _LCVectorStore

    HAS_LANGCHAIN = True
except ImportError:  # pragma: no cover - tested with fallback too
    _LCDocument = None  # type: ignore[assignment]
    _LCBaseRetriever = object  # type: ignore[assignment,misc]
    _LCVectorStore = object  # type: ignore[assignment,misc]
    HAS_LANGCHAIN = False


@dataclass
class KoshaDocument:
    """Lightweight LangChain-compatible Document fallback when langchain-core is not installed."""

    page_content: str
    metadata: dict[str, Any] = field(default_factory=dict)
    id: str | None = None


def _make_document(page_content: str, metadata: dict[str, Any], doc_id: str | None = None) -> Any:
    if _LCDocument is not None:
        return _LCDocument(page_content=page_content, metadata=metadata, id=doc_id)
    return KoshaDocument(page_content=page_content, metadata=metadata, id=doc_id)


def _combine_filters(base: Any, extra: Any) -> Any:
    if base and extra:
        return F.all_of(base, extra)
    return extra if extra is not None else base


def _embed_query(embedding: Any, text: str) -> list[float]:
    if hasattr(embedding, "embed_query"):
        return list(embedding.embed_query(text))
    if callable(embedding):
        return list(embedding(text))
    raise KoshaConfigError("embedding must expose embed_query(text) or be callable")


async def _aembed_query(embedding: Any, text: str) -> list[float]:
    if hasattr(embedding, "aembed_query"):
        return list(await embedding.aembed_query(text))
    return _embed_query(embedding, text)


def _embed_documents(embedding: Any, texts: list[str]) -> list[list[float]]:
    if hasattr(embedding, "embed_documents"):
        return [list(v) for v in embedding.embed_documents(texts)]
    if callable(embedding):
        return [list(embedding(t)) for t in texts]
    raise KoshaConfigError("embedding must expose embed_documents(texts) or be callable")


async def _aembed_documents(embedding: Any, texts: list[str]) -> list[list[float]]:
    if hasattr(embedding, "aembed_documents"):
        return [list(v) for v in await embedding.aembed_documents(texts)]
    return _embed_documents(embedding, texts)


def _hit_to_document(
    hit: Mapping[str, Any],
    content_field: str,
    diagnostics: Mapping[str, Any],
    include_diagnostics: bool,
) -> Any:
    doc = dict(hit.get("document") or {})
    raw_content = doc.pop(content_field, "")
    page_content = raw_content if isinstance(raw_content, str) else ("" if raw_content is None else str(raw_content))
    metadata: dict[str, Any] = {**doc, "id": hit.get("id")}
    if hit.get("score") is not None:
        metadata["score"] = hit["score"]
    if hit.get("highlight") is not None:
        metadata["highlight"] = hit["highlight"]
    if hit.get("rank_details") is not None:
        metadata["rank_details"] = hit["rank_details"]
    if hit.get("fused_score") is not None:
        metadata["fused_score"] = hit["fused_score"]
    if include_diagnostics:
        metadata["kosha_diagnostics"] = dict(diagnostics)
    return _make_document(page_content=page_content, metadata=metadata, doc_id=hit.get("id"))


class _KoshaRetrieverImpl:
    """Shared sync/async retrieval logic strictly over ``Namespace`` / ``AsyncNamespace``."""

    def __init__(
        self,
        namespace: Namespace | AsyncNamespace,
        *,
        mode: str = "bm25",
        content_field: str = "text",
        vector_field: str | None = None,
        embedding: Any = None,
        k: int = 5,
        hybrid_k: int = 50,
        rank_constant: int | None = None,
        filter: Mapping[str, Any] | None = None,
        operator: str | None = None,
        consistency: str | None = None,
        select: Sequence[str] | None = None,
        rerank: Mapping[str, Any] | None = None,
        include_diagnostics: bool = True,
    ) -> None:
        if mode not in ("bm25", "semantic", "hybrid"):
            raise KoshaConfigError(f"mode must be 'bm25', 'semantic', or 'hybrid', got {mode!r}")
        if mode in ("semantic", "hybrid") and not vector_field:
            raise KoshaConfigError(f"KoshaRetriever mode {mode!r} requires vector_field")
        self.namespace = namespace
        self.mode = mode
        self.content_field = content_field
        self.vector_field = vector_field
        self.embedding = embedding
        self.k = k
        self.hybrid_k = hybrid_k
        self.rank_constant = rank_constant
        self.filter = filter
        self.operator = operator
        self.consistency = consistency
        self.select = list(select) if select is not None else None
        self.rerank = dict(rerank) if rerank is not None else None
        self.include_diagnostics = include_diagnostics
        self.last_diagnostics: dict[str, Any] = {}

    def _run_sync(self, query: str, *, filter: Any = None, k: int | None = None) -> list[Any]:
        if isinstance(self.namespace, AsyncNamespace):
            raise KoshaConfigError("Use ainvoke()/aget_relevant_documents() with an AsyncNamespace")
        limit = k if k is not None else self.k
        eff_filter = _combine_filters(self.filter, filter)
        if self.mode == "bm25":
            kwargs: dict[str, Any] = {"limit": limit}
            if eff_filter is not None:
                kwargs["filter"] = eff_filter
            if self.operator is not None:
                kwargs["operator"] = self.operator
            if self.select is not None:
                kwargs["select"] = self.select
            if self.rerank is not None:
                kwargs["rerank"] = self.rerank
            if self.consistency is not None:
                kwargs["consistency"] = self.consistency
            res = self.namespace.search(query, **kwargs)
        elif self.mode == "semantic":
            vec = _embed_query(self.embedding, query) if self.embedding is not None else None
            res = self.namespace.semantic_search(
                self.vector_field or "",
                text=None if vec is not None else query,
                vector=vec,
                k=limit,
                filter=eff_filter,
                select=self.select,
                rerank=self.rerank,
                consistency=self.consistency,
            )
        else:
            vec = _embed_query(self.embedding, query) if self.embedding is not None else None
            res = self.namespace.hybrid_search(
                query,
                self.vector_field or "",
                vector=vec,
                k=self.hybrid_k,
                limit=limit,
                filter=eff_filter,
                select=self.select,
                rerank=self.rerank,
                rank_constant=self.rank_constant,
                consistency=self.consistency,
            )
        self.last_diagnostics = dict(res.get("diagnostics") or {})
        return [
            _hit_to_document(h, self.content_field, self.last_diagnostics, self.include_diagnostics)
            for h in res.get("hits") or []
        ]

    async def _run_async(self, query: str, *, filter: Any = None, k: int | None = None) -> list[Any]:
        if not isinstance(self.namespace, AsyncNamespace):
            return self._run_sync(query, filter=filter, k=k)
        limit = k if k is not None else self.k
        eff_filter = _combine_filters(self.filter, filter)
        if self.mode == "bm25":
            kwargs: dict[str, Any] = {"limit": limit}
            if eff_filter is not None:
                kwargs["filter"] = eff_filter
            if self.operator is not None:
                kwargs["operator"] = self.operator
            if self.select is not None:
                kwargs["select"] = self.select
            if self.rerank is not None:
                kwargs["rerank"] = self.rerank
            if self.consistency is not None:
                kwargs["consistency"] = self.consistency
            res = await self.namespace.search(query, **kwargs)
        elif self.mode == "semantic":
            vec = await _aembed_query(self.embedding, query) if self.embedding is not None else None
            res = await self.namespace.semantic_search(
                self.vector_field or "",
                text=None if vec is not None else query,
                vector=vec,
                k=limit,
                filter=eff_filter,
                select=self.select,
                rerank=self.rerank,
                consistency=self.consistency,
            )
        else:
            vec = await _aembed_query(self.embedding, query) if self.embedding is not None else None
            res = await self.namespace.hybrid_search(
                query,
                self.vector_field or "",
                vector=vec,
                k=self.hybrid_k,
                limit=limit,
                filter=eff_filter,
                select=self.select,
                rerank=self.rerank,
                rank_constant=self.rank_constant,
                consistency=self.consistency,
            )
        self.last_diagnostics = dict(res.get("diagnostics") or {})
        return [
            _hit_to_document(h, self.content_field, self.last_diagnostics, self.include_diagnostics)
            for h in res.get("hits") or []
        ]


if HAS_LANGCHAIN:  # pragma: no cover - active when langchain-core is installed

    class KoshaRetriever(_LCBaseRetriever):  # type: ignore[misc]
        """LangChain ``BaseRetriever`` backed by a Kosha ``Namespace`` or ``AsyncNamespace``."""

        namespace: Any
        mode: str = "bm25"
        content_field: str = "text"
        vector_field: str | None = None
        embedding: Any = None
        k: int = 5
        hybrid_k: int = 50
        rank_constant: int | None = None
        filter: dict[str, Any] | None = None
        operator: str | None = None
        consistency: str | None = None
        select: list[str] | None = None
        rerank: dict[str, Any] | None = None
        include_diagnostics: bool = True
        last_diagnostics: dict[str, Any] = {}

        def __init__(self, **data: Any) -> None:
            super().__init__(**data)
            self._impl()

        def _impl(self) -> _KoshaRetrieverImpl:
            return _KoshaRetrieverImpl(
                self.namespace,
                mode=self.mode,
                content_field=self.content_field,
                vector_field=self.vector_field,
                embedding=self.embedding,
                k=self.k,
                hybrid_k=self.hybrid_k,
                rank_constant=self.rank_constant,
                filter=self.filter,
                operator=self.operator,
                consistency=self.consistency,
                select=self.select,
                rerank=self.rerank,
                include_diagnostics=self.include_diagnostics,
            )

        def _get_relevant_documents(self, query: str, *, run_manager: Any = None, **kwargs: Any) -> list[Any]:
            impl = self._impl()
            docs = impl._run_sync(query, filter=kwargs.get("filter"), k=kwargs.get("k"))
            self.last_diagnostics = impl.last_diagnostics
            return docs

        async def _aget_relevant_documents(self, query: str, *, run_manager: Any = None, **kwargs: Any) -> list[Any]:
            impl = self._impl()
            docs = await impl._run_async(query, filter=kwargs.get("filter"), k=kwargs.get("k"))
            self.last_diagnostics = impl.last_diagnostics
            return docs

else:

    class KoshaRetriever(_KoshaRetrieverImpl):  # type: ignore[no-redef]
        """LangChain-compatible retriever backed by a Kosha ``Namespace`` or ``AsyncNamespace``."""

        def get_relevant_documents(self, query: str, *, filter: Any = None, k: int | None = None) -> list[Any]:
            return self._run_sync(query, filter=filter, k=k)

        async def aget_relevant_documents(self, query: str, *, filter: Any = None, k: int | None = None) -> list[Any]:
            return await self._run_async(query, filter=filter, k=k)

        def invoke(self, query: str, config: Any = None, **kwargs: Any) -> list[Any]:
            return self._run_sync(query, filter=kwargs.get("filter"), k=kwargs.get("k"))

        async def ainvoke(self, query: str, config: Any = None, **kwargs: Any) -> list[Any]:
            return await self._run_async(query, filter=kwargs.get("filter"), k=kwargs.get("k"))


class KoshaVectorStore(_LCVectorStore):  # type: ignore[misc]
    """LangChain VectorStore layered over Kosha's public ``Namespace`` / ``AsyncNamespace``.

    Supports dense vector kNN (client-side or server-side embeddings), lexical BM25,
    hybrid RRF, metadata filters, and diagnostics passthrough.
    """

    def __init__(
        self,
        namespace: Namespace | AsyncNamespace,
        *,
        vector_field: str = "embedding",
        content_field: str = "text",
        embedding: Any = None,
        consistency: str | None = None,
        include_diagnostics: bool = True,
    ) -> None:
        self.namespace = namespace
        self.vector_field = vector_field
        self.content_field = content_field
        self.embedding = embedding
        self.consistency = consistency
        self.include_diagnostics = include_diagnostics
        self.last_diagnostics: dict[str, Any] = {}

    @property
    def embeddings(self) -> Any:
        return self.embedding

    def add_texts(
        self,
        texts: Iterable[str],
        metadatas: list[dict[str, Any]] | None = None,
        *,
        ids: list[str] | None = None,
        **kwargs: Any,
    ) -> list[str]:
        if isinstance(self.namespace, AsyncNamespace):
            raise KoshaConfigError("Use aadd_texts() with an AsyncNamespace")
        text_list = list(texts)
        if not text_list:
            return []
        doc_ids = list(ids) if ids is not None else [uuid.uuid4().hex for _ in text_list]
        vectors = _embed_documents(self.embedding, text_list) if self.embedding is not None else None
        rows = []
        for i, text in enumerate(text_list):
            meta = dict(metadatas[i]) if metadatas and i < len(metadatas) else {}
            rows.append(
                {
                    **meta,
                    "id": doc_ids[i],
                    self.content_field: text,
                    self.vector_field: vectors[i] if vectors is not None else text,
                }
            )
        ns = self.namespace.with_options(types={self.vector_field: "vector"}) if vectors is not None else self.namespace
        ns.upsert(rows)
        return doc_ids

    async def aadd_texts(
        self,
        texts: Iterable[str],
        metadatas: list[dict[str, Any]] | None = None,
        *,
        ids: list[str] | None = None,
        **kwargs: Any,
    ) -> list[str]:
        if not isinstance(self.namespace, AsyncNamespace):
            return self.add_texts(texts, metadatas, ids=ids, **kwargs)
        text_list = list(texts)
        if not text_list:
            return []
        doc_ids = list(ids) if ids is not None else [uuid.uuid4().hex for _ in text_list]
        vectors = await _aembed_documents(self.embedding, text_list) if self.embedding is not None else None
        rows = []
        for i, text in enumerate(text_list):
            meta = dict(metadatas[i]) if metadatas and i < len(metadatas) else {}
            rows.append(
                {
                    **meta,
                    "id": doc_ids[i],
                    self.content_field: text,
                    self.vector_field: vectors[i] if vectors is not None else text,
                }
            )
        ns = self.namespace.with_options(types={self.vector_field: "vector"}) if vectors is not None else self.namespace
        await ns.upsert(rows)
        return doc_ids

    def add_documents(self, documents: Sequence[Any], **kwargs: Any) -> list[str]:
        texts = [d.page_content for d in documents]
        metadatas = [dict(getattr(d, "metadata", {}) or {}) for d in documents]
        ids = kwargs.pop("ids", None)
        if ids is None and all(getattr(d, "id", None) for d in documents):
            ids = [str(d.id) for d in documents]
        return self.add_texts(texts, metadatas, ids=ids, **kwargs)

    async def aadd_documents(self, documents: Sequence[Any], **kwargs: Any) -> list[str]:
        texts = [d.page_content for d in documents]
        metadatas = [dict(getattr(d, "metadata", {}) or {}) for d in documents]
        ids = kwargs.pop("ids", None)
        if ids is None and all(getattr(d, "id", None) for d in documents):
            ids = [str(d.id) for d in documents]
        return await self.aadd_texts(texts, metadatas, ids=ids, **kwargs)

    def similarity_search_with_score(
        self,
        query: str,
        k: int = 5,
        filter: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> list[tuple[Any, float]]:
        if isinstance(self.namespace, AsyncNamespace):
            raise KoshaConfigError("Use asimilarity_search_with_score() with an AsyncNamespace")
        vec = _embed_query(self.embedding, query) if self.embedding is not None else None
        res = self.namespace.semantic_search(
            self.vector_field,
            text=None if vec is not None else query,
            vector=vec,
            k=k,
            filter=filter,
            consistency=kwargs.get("consistency", self.consistency),
        )
        self.last_diagnostics = dict(res.get("diagnostics") or {})
        return [
            (
                _hit_to_document(h, self.content_field, self.last_diagnostics, self.include_diagnostics),
                float(h.get("score") or 0.0),
            )
            for h in res.get("hits") or []
        ]

    async def asimilarity_search_with_score(
        self,
        query: str,
        k: int = 5,
        filter: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> list[tuple[Any, float]]:
        if not isinstance(self.namespace, AsyncNamespace):
            return self.similarity_search_with_score(query, k=k, filter=filter, **kwargs)
        vec = await _aembed_query(self.embedding, query) if self.embedding is not None else None
        res = await self.namespace.semantic_search(
            self.vector_field,
            text=None if vec is not None else query,
            vector=vec,
            k=k,
            filter=filter,
            consistency=kwargs.get("consistency", self.consistency),
        )
        self.last_diagnostics = dict(res.get("diagnostics") or {})
        return [
            (
                _hit_to_document(h, self.content_field, self.last_diagnostics, self.include_diagnostics),
                float(h.get("score") or 0.0),
            )
            for h in res.get("hits") or []
        ]

    def similarity_search(
        self,
        query: str,
        k: int = 5,
        filter: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        return [doc for doc, _ in self.similarity_search_with_score(query, k=k, filter=filter, **kwargs)]

    async def asimilarity_search(
        self,
        query: str,
        k: int = 5,
        filter: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        return [doc for doc, _ in await self.asimilarity_search_with_score(query, k=k, filter=filter, **kwargs)]

    def hybrid_search(
        self,
        query: str,
        *,
        k: int = 50,
        limit: int = 5,
        filter: Mapping[str, Any] | None = None,
        rank_constant: int | None = None,
        consistency: str | None = None,
    ) -> list[Any]:
        if isinstance(self.namespace, AsyncNamespace):
            raise KoshaConfigError("Use ahybrid_search() with an AsyncNamespace")
        vec = _embed_query(self.embedding, query) if self.embedding is not None else None
        res = self.namespace.hybrid_search(
            query,
            self.vector_field,
            vector=vec,
            k=k,
            limit=limit,
            filter=filter,
            rank_constant=rank_constant,
            consistency=consistency or self.consistency,
        )
        self.last_diagnostics = dict(res.get("diagnostics") or {})
        return [
            _hit_to_document(h, self.content_field, self.last_diagnostics, self.include_diagnostics)
            for h in res.get("hits") or []
        ]

    async def ahybrid_search(
        self,
        query: str,
        *,
        k: int = 50,
        limit: int = 5,
        filter: Mapping[str, Any] | None = None,
        rank_constant: int | None = None,
        consistency: str | None = None,
    ) -> list[Any]:
        if not isinstance(self.namespace, AsyncNamespace):
            return self.hybrid_search(
                query, k=k, limit=limit, filter=filter, rank_constant=rank_constant, consistency=consistency
            )
        vec = await _aembed_query(self.embedding, query) if self.embedding is not None else None
        res = await self.namespace.hybrid_search(
            query,
            self.vector_field,
            vector=vec,
            k=k,
            limit=limit,
            filter=filter,
            rank_constant=rank_constant,
            consistency=consistency or self.consistency,
        )
        self.last_diagnostics = dict(res.get("diagnostics") or {})
        return [
            _hit_to_document(h, self.content_field, self.last_diagnostics, self.include_diagnostics)
            for h in res.get("hits") or []
        ]

    def lexical_search(
        self,
        query: str,
        *,
        limit: int = 5,
        filter: Mapping[str, Any] | None = None,
        operator: str | None = None,
    ) -> list[Any]:
        if isinstance(self.namespace, AsyncNamespace):
            raise KoshaConfigError("Use KoshaRetriever(..., mode='bm25').ainvoke() with AsyncNamespace")
        kwargs: dict[str, Any] = {"limit": limit}
        if filter is not None:
            kwargs["filter"] = filter
        if operator is not None:
            kwargs["operator"] = operator
        if self.consistency is not None:
            kwargs["consistency"] = self.consistency
        res = self.namespace.search(query, **kwargs)
        self.last_diagnostics = dict(res.get("diagnostics") or {})
        return [
            _hit_to_document(h, self.content_field, self.last_diagnostics, self.include_diagnostics)
            for h in res.get("hits") or []
        ]

    def delete(self, ids: list[str] | None = None, *, filter: Mapping[str, Any] | None = None, **kwargs: Any) -> bool:
        if isinstance(self.namespace, AsyncNamespace):
            raise KoshaConfigError("Use adelete() with an AsyncNamespace")
        if ids:
            self.namespace.delete(ids)
            return True
        if filter:
            self.namespace.delete_where(filter)
            return True
        raise KoshaConfigError("delete() requires ids or filter")

    async def adelete(
        self, ids: list[str] | None = None, *, filter: Mapping[str, Any] | None = None, **kwargs: Any
    ) -> bool:
        if not isinstance(self.namespace, AsyncNamespace):
            return self.delete(ids, filter=filter, **kwargs)
        if ids:
            await self.namespace.delete(ids)
            return True
        if filter:
            await self.namespace.delete_where(filter)
            return True
        raise KoshaConfigError("adelete() requires ids or filter")

    def as_retriever(self, **kwargs: Any) -> KoshaRetriever:
        mode = kwargs.pop("mode", "semantic")
        return KoshaRetriever(
            namespace=self.namespace,
            mode=mode,
            vector_field=self.vector_field,
            content_field=self.content_field,
            embedding=self.embedding,
            consistency=kwargs.pop("consistency", self.consistency),
            include_diagnostics=kwargs.pop("include_diagnostics", self.include_diagnostics),
            **kwargs,
        )

    @classmethod
    def from_texts(
        cls,
        texts: list[str],
        embedding: Any = None,
        metadatas: list[dict[str, Any]] | None = None,
        *,
        namespace: Namespace | None = None,
        ids: list[str] | None = None,
        **kwargs: Any,
    ) -> KoshaVectorStore:
        if namespace is None:
            raise KoshaConfigError("KoshaVectorStore.from_texts() requires namespace=")
        store = cls(namespace=namespace, embedding=embedding, **kwargs)
        store.add_texts(texts, metadatas=metadatas, ids=ids)
        return store
