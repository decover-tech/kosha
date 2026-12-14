"""End-to-end LangChain adapter example against a live Kosha server.

    export KOSHA_HOST=http://localhost:8080 KOSHA_API_KEY=sk-kosha-dev
    python clients/examples/ai-adapters/python/langchain_example.py
"""

from __future__ import annotations

import math
import uuid

from kosha_client import NATURAL_LANGUAGE_SCHEMA, F, Kosha
from kosha_client.adapters.langchain import KoshaRetriever, KoshaVectorStore


def toy_embed(text: str) -> list[float]:
    lower = text.lower()
    terms = ["kosha", "s3", "bm25", "vector", "hybrid", "vacation", "contract", "memory"]
    vec = [1.0 if t in lower else 0.05 for t in terms]
    norm = math.sqrt(sum(x * x for x in vec)) or 1.0
    return [x / norm for x in vec]


class ToyEmbeddings:
    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        return [toy_embed(t) for t in texts]

    def embed_query(self, text: str) -> list[float]:
        return toy_embed(text)


def main() -> None:
    ns_name = f"ai-lc-{uuid.uuid4().hex[:8]}"
    with Kosha() as kosha:
        ns = kosha.namespace(ns_name, types={"topic": "keyword", "emb": "vector"})
        ns.create(
            schema={
                **NATURAL_LANGUAGE_SCHEMA,
                "fields": {
                    "text": {"type": "text", "stored": True, "indexed": True},
                    "topic": {"type": "keyword", "stored": True, "indexed": True},
                    "emb": {"type": "vector", "stored": True, "indexed": True},
                },
            }
        )
        try:
            store = KoshaVectorStore(ns, vector_field="emb", embedding=ToyEmbeddings())
            store.add_texts(
                [
                    "Kosha stores immutable segments on S3 and serves BM25 search.",
                    "Vector kNN and hybrid RRF fuse lexical and semantic matches.",
                    "Employees receive 20 vacation days per calendar year.",
                ],
                metadatas=[{"topic": "arch"}, {"topic": "search"}, {"topic": "hr"}],
                ids=["arch-1", "search-1", "hr-1"],
            )

            # 1. Semantic vector search + diagnostics passthrough
            sem = store.similarity_search_with_score("vector hybrid", k=2)
            assert sem and sem[0][0].id == "search-1", sem
            assert "kosha_diagnostics" in sem[0][0].metadata

            # 2. Metadata-filtered semantic search
            filtered = store.similarity_search("kosha s3", k=2, filter=F.eq("topic", "arch"))
            assert [d.id for d in filtered] == ["arch-1"], filtered

            # 3. Hybrid RRF search
            hybrid = store.hybrid_search("BM25 vector hybrid", limit=2, rank_constant=60)
            assert hybrid, hybrid

            # 4. Lexical BM25 retriever
            retriever = KoshaRetriever(namespace=ns, mode="bm25", operator="or", k=2)
            lex = retriever.invoke("how many vacation days?")
            assert lex and lex[0].id == "hr-1", lex

            print("ai-adapters (python/langchain): ok")
        finally:
            ns.drop()


if __name__ == "__main__":
    main()
