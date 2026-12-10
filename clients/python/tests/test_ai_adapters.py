"""Unit tests for kosha_client.adapters (LangChain, LlamaIndex, OpenAI/Anthropic tools)."""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import pytest

from kosha_client import AsyncKosha, F, Kosha, KoshaConfigError
from kosha_client.adapters import (
    AsyncKoshaToolRunner,
    KoshaLlamaIndexRetriever,
    KoshaLlamaIndexVectorStore,
    KoshaRetriever,
    KoshaTextNode,
    KoshaToolRunner,
    KoshaVectorStore,
    anthropic_tools,
    openai_tools,
)

from test_sdk import FakeTransport


class AsyncFakeTransport(FakeTransport):
    async def request(self, method: str, path: str, body=None, **kwargs):
        return super().request(method, path, body, **kwargs)


def _search_response(doc_id: str = "d1", text: str = "Kosha S3 search") -> dict:
    return {
        "results": [
            {
                "doc_id": doc_id,
                "score": 4.2,
                "fields": [
                    {"name": "text", "field_type": "Text", "value": text},
                    {"name": "topic", "field_type": "Keyword", "value": "search"},
                    {"name": "id", "field_type": "Keyword", "value": doc_id},
                ],
                "highlight": {"text": ["<b>Kosha</b> S3 search"]},
                "rank_details": {"lexical_rank": 1},
            }
        ],
        "total_hits": 1,
        "total_hits_relation": "eq",
        "knn_mode": "exact",
        "consistency_fallback": "publication in progress",
    }


def test_langchain_retriever_and_vectorstore_sync():
    k = Kosha("http://kosha.test", api_key="k")
    k._t = t = FakeTransport({"search": _search_response(), "documents": {"indexed_count": 1}, "delete": {"deleted": 1}})
    ns = k.namespace("kb")

    class FakeEmb:
        def embed_documents(self, texts):
            return [[0.1, 0.2, 0.3, 0.4] for _ in texts]

        def embed_query(self, text):
            return [0.1, 0.2, 0.3, 0.4]

    store = KoshaVectorStore(ns, vector_field="emb", embedding=FakeEmb())
    ids = store.add_texts(["Kosha S3 search"], metadatas=[{"topic": "search"}], ids=["d1"])
    assert ids == ["d1"]
    assert t.calls[0][1].endswith("/documents")

    hits = store.similarity_search_with_score("kosha", k=3, filter=F.eq("topic", "search"))
    assert len(hits) == 1
    doc, score = hits[0]
    assert doc.page_content == "Kosha S3 search"
    assert score == 4.2
    assert doc.metadata["topic"] == "search"
    assert doc.metadata["kosha_diagnostics"]["knn_mode"] == "exact"
    assert store.last_diagnostics["consistency_fallback"] == "publication in progress"

    hybrid = store.hybrid_search("kosha", k=20, limit=3, rank_constant=60)
    assert len(hybrid) == 1
    assert t.calls[2][2]["mode"] == "hybrid"
    assert t.calls[2][2]["rank"] == {"rrf": {"rank_constant": 60}}

    bm25 = KoshaRetriever(namespace=ns, mode="bm25", operator="or", k=4)
    lex_docs = bm25.invoke("kosha")
    assert len(lex_docs) == 1
    assert t.calls[3][2]["operator"] == "or"
    assert bm25.last_diagnostics["knn_mode"] == "exact"

    assert store.delete(ids=["d1"]) is True
    with pytest.raises(KoshaConfigError):
        KoshaRetriever(namespace=ns, mode="semantic")


def test_langchain_async_retriever_and_vectorstore():
    async def run():
        k = AsyncKosha("http://kosha.test", api_key="k")
        k._t = t = AsyncFakeTransport({"search": _search_response("a1", "async doc"), "documents": {"indexed_count": 1}})
        ns = k.namespace("kb")
        store = KoshaVectorStore(ns, vector_field="emb")
        ids = await store.aadd_texts(["async doc"], ids=["a1"])
        assert ids == ["a1"]
        docs = await store.asimilarity_search("async", k=2)
        assert docs[0].page_content == "async doc"
        assert docs[0].metadata["kosha_diagnostics"]["knn_mode"] == "exact"
        retriever = store.as_retriever(mode="hybrid", k=3)
        hdocs = await retriever.ainvoke("async")
        assert len(hdocs) == 1
        assert t.calls[-1][2]["mode"] == "hybrid"

    asyncio.run(run())


def test_llamaindex_retriever_and_vectorstore():
    k = Kosha("http://kosha.test", api_key="k")
    k._t = t = FakeTransport({"search": _search_response("n1", "LlamaIndex node"), "documents": {"indexed_count": 1}, "delete": {"deleted": 1}})
    ns = k.namespace("llama")

    store = KoshaLlamaIndexVectorStore(ns, vector_field="emb")
    ids = store.add([KoshaTextNode(id_="n1", text="LlamaIndex node", metadata={"year": 2026}, embedding=[1.0] * 8)])
    assert ids == ["n1"]

    # Translate MetadataFilters duck-type (eq + gte)
    meta_filters = SimpleNamespace(
        condition="and",
        filters=[
            SimpleNamespace(key="topic", value="search", operator="=="),
            SimpleNamespace(key="year", value=2020, operator=">="),
        ],
    )
    query = SimpleNamespace(mode="hybrid", query_str="llama", query_embedding=[1.0] * 8, similarity_top_k=3, filters=meta_filters)
    res = store.query(query)
    assert res.ids == ["n1"]
    assert res.nodes[0].text == "LlamaIndex node"
    assert res.nodes[0].metadata["kosha_diagnostics"]["knn_mode"] == "exact"
    assert t.calls[1][2]["mode"] == "hybrid"
    assert t.calls[1][2]["filter"] == {"bool": {"must": [{"term": {"topic": "search"}}, {"range": {"year": {"gte": "2020"}}}]}}

    retriever = KoshaLlamaIndexRetriever(ns, mode="bm25", operator="or", similarity_top_k=4)
    nodes = retriever.retrieve("llama")
    assert len(nodes) == 1 and nodes[0].score == 4.2
    assert retriever.last_diagnostics["knn_mode"] == "exact"

    store.delete("n1")
    assert t.calls[-1][1].endswith("/delete")


def test_openai_and_anthropic_tool_runners():
    assert [t["function"]["name"] for t in openai_tools()] == ["kosha_search", "kosha_get", "kosha_count"]
    assert len(openai_tools(include_vector=True)) == 5
    assert [t["name"] for t in anthropic_tools(include_vector=True)] == [
        "kosha_search",
        "kosha_semantic_search",
        "kosha_hybrid_search",
        "kosha_get",
        "kosha_count",
    ]

    k = Kosha("http://kosha.test", api_key="k")
    k._t = FakeTransport({"search": _search_response("t1", "tool doc")})
    runner = KoshaToolRunner(k.namespace("docs"), vector_field="emb", base_filter=F.eq("tenant", "acme"))

    msg = runner.openai_tool_message("call_1", "kosha_search", json.dumps({"query": "tool", "limit": 2}))
    assert msg["role"] == "tool" and msg["tool_call_id"] == "call_1"
    payload = json.loads(msg["content"])
    assert payload["hits"][0]["id"] == "t1"
    assert payload["diagnostics"]["knn_mode"] == "exact"

    block = runner.anthropic_tool_result("tu_1", "kosha_hybrid_search", {"query": "tool", "vector": [1.0] * 8})
    assert block["type"] == "tool_result" and block["tool_use_id"] == "tu_1"

    with pytest.raises(KoshaConfigError):
        runner.execute("nonexistent_tool", {})

    async def run_async():
        ak = AsyncKosha("http://kosha.test", api_key="k")
        ak._t = AsyncFakeTransport({"search": _search_response("t2", "async tool doc")})
        arunner = AsyncKoshaToolRunner(ak.namespace("docs"), vector_field="emb")
        res = await arunner.anthropic_tool_result("tu_2", "kosha_count", {})
        assert json.loads(res["content"])["count"] == 1

    asyncio.run(run_async())
