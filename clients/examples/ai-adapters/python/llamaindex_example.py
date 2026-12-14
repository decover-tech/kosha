"""End-to-end LlamaIndex adapter example against a live Kosha server.

    export KOSHA_HOST=http://localhost:8080 KOSHA_API_KEY=sk-kosha-dev
    python clients/examples/ai-adapters/python/llamaindex_example.py
"""

from __future__ import annotations

import math
import uuid
from types import SimpleNamespace

from kosha_client import NATURAL_LANGUAGE_SCHEMA, Kosha
from kosha_client.adapters.llamaindex import (
    KoshaLlamaIndexRetriever,
    KoshaLlamaIndexVectorStore,
    KoshaTextNode,
)


def toy_embed(text: str) -> list[float]:
    lower = text.lower()
    terms = ["kosha", "s3", "bm25", "vector", "hybrid", "vacation", "contract", "memory"]
    vec = [1.0 if t in lower else 0.05 for t in terms]
    norm = math.sqrt(sum(x * x for x in vec)) or 1.0
    return [x / norm for x in vec]


def main() -> None:
    ns_name = f"ai-li-{uuid.uuid4().hex[:8]}"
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
            store = KoshaLlamaIndexVectorStore(ns, vector_field="emb")
            nodes = [
                KoshaTextNode(
                    id_="li-1",
                    text="Kosha runs BM25 lexical search over S3 segments.",
                    metadata={"topic": "arch"},
                    embedding=toy_embed("Kosha BM25 S3"),
                ),
                KoshaTextNode(
                    id_="li-2",
                    text="Hybrid RRF combines BM25 and dense vector similarity.",
                    metadata={"topic": "search"},
                    embedding=toy_embed("hybrid vector"),
                ),
            ]
            assert store.add(nodes) == ["li-1", "li-2"]

            # Dense kNN query with MetadataFilters
            filters = SimpleNamespace(
                condition="and",
                filters=[SimpleNamespace(key="topic", value="search", operator="==")],
            )
            qres = store.query(
                SimpleNamespace(
                    mode="default",
                    query_str="vector",
                    query_embedding=toy_embed("hybrid vector"),
                    similarity_top_k=2,
                    filters=filters,
                )
            )
            assert qres.ids == ["li-2"], qres
            assert "kosha_diagnostics" in qres.nodes[0].metadata

            # Hybrid retriever
            retriever = KoshaLlamaIndexRetriever(
                ns, mode="hybrid", vector_field="emb", embed_model=toy_embed, similarity_top_k=2
            )
            hits = retriever.retrieve("hybrid vector")
            assert hits and hits[0].node.id_ == "li-2", hits

            print("ai-adapters (python/llamaindex): ok")
        finally:
            ns.drop()


if __name__ == "__main__":
    main()
