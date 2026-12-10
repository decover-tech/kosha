"""Unit tests for dual-write and shadow-read cutover helpers (#966)."""

from __future__ import annotations

import asyncio
import random

import pytest

from kosha_client import (
    AsyncShadowReader,
    CutoverMode,
    DualWriter,
    ShadowComparison,
    ShadowReader,
    compute_top_k_overlap,
    extract_hit_ids,
)


def test_dual_writer_shadow_and_primary_kosha_modes():
    primary_docs: list[dict] = []
    kosha_docs: list[dict] = []
    deleted_primary: list[str] = []
    deleted_kosha: list[str] = []

    writer = DualWriter(
        primary_upsert=lambda docs: primary_docs.extend(docs) or "primary-ok",
        kosha_upsert=lambda docs: kosha_docs.extend(docs) or "kosha-ok",
        primary_delete=lambda ids: deleted_primary.extend(ids) or "primary-del",
        kosha_delete=lambda ids: deleted_kosha.extend(ids) or "kosha-del",
        mode=CutoverMode.SHADOW,
    )

    assert writer.upsert([{"id": "1", "title": "a"}]) == "primary-ok"
    assert writer.delete(["1"]) == "primary-del"
    assert len(primary_docs) == 1
    assert len(kosha_docs) == 1
    assert deleted_primary == ["1"]
    assert deleted_kosha == ["1"]
    assert writer.stats.primary_writes == 1
    assert writer.stats.secondary_writes == 1
    assert writer.stats.primary_deletes == 1
    assert writer.stats.secondary_deletes == 1

    # Flip traffic to Kosha primary
    writer.mode = CutoverMode.PRIMARY_KOSHA
    assert writer.upsert([{"id": "2", "title": "b"}]) == "kosha-ok"
    assert len(primary_docs) == 2
    assert len(kosha_docs) == 2


def test_dual_writer_isolates_secondary_errors():
    errors: list[tuple[str, Exception]] = []

    def failing_kosha(_docs):
        raise RuntimeError("kosha unavailable")

    writer = DualWriter(
        primary_upsert=lambda docs: f"ok:{len(docs)}",
        kosha_upsert=failing_kosha,
        async_secondary=True,
        on_error=lambda op, exc: errors.append((op, exc)),
    )
    try:
        res = writer.upsert([{"id": "1"}])
        writer.flush_pending(timeout=5.0)
    finally:
        writer.close()

    assert res == "ok:1"
    assert writer.stats.primary_writes == 1
    assert writer.stats.secondary_errors == 1
    assert len(errors) == 1
    assert errors[0][0] == "upsert"


def test_shadow_reader_compares_es_and_kosha_shapes_and_isolates_errors():
    comparisons: list[ShadowComparison] = []
    errors: list[str] = []

    def es_search(query: str):
        return {"hits": {"hits": [{"_id": "d1"}, {"_id": "d2"}, {"_id": "d3"}]}}

    def kosha_search(query: str):
        if query == "boom":
            raise RuntimeError("timeout")
        return {"hits": [{"id": "d1"}, {"id": "d3"}, {"id": "d4"}]}

    reader = ShadowReader(
        primary_read=es_search,
        kosha_read=kosha_search,
        sample_rate=1.0,
        top_k=3,
        on_comparison=comparisons.append,
        on_error=lambda op, _exc: errors.append(op),
    )
    try:
        resp = reader.read("hello", operation="bm25")
        assert resp["hits"]["hits"][0]["_id"] == "d1"
        resp2 = reader.read("boom", operation="bm25_err")
        assert resp2["hits"]["hits"][0]["_id"] == "d1"
        reader.flush_pending(timeout=5.0)
    finally:
        reader.close()

    assert reader.stats.total_reads == 2
    assert reader.stats.shadowed_reads == 2
    assert reader.stats.shadow_errors == 1
    assert reader.stats.comparisons == 1
    assert reader.stats.mean_overlap == pytest.approx(2.0 / 3.0)
    assert errors == ["bm25_err"]
    assert len(comparisons) == 2


def test_async_shadow_reader_sampling_and_overlap():
    comparisons: list[ShadowComparison] = []

    async def primary(q: str):
        return {"hits": [{"id": "a"}, {"id": "b"}]}

    async def kosha(q: str):
        await asyncio.sleep(0.001)
        return {"hits": [{"id": "a"}, {"id": "b"}]}

    async def run():
        reader = AsyncShadowReader(
            primary_read=primary,
            kosha_read=kosha,
            sample_rate=0.5,
            top_k=2,
            on_comparison=comparisons.append,
            rng=random.Random(7),
        )
        for i in range(10):
            out = await reader.read(f"q{i}")
            assert len(out["hits"]) == 2
        await reader.flush_pending()
        return reader

    reader = asyncio.run(run())
    assert reader.stats.total_reads == 10
    assert 0 < reader.stats.shadowed_reads < 10
    assert reader.stats.mean_overlap == pytest.approx(1.0)
    assert len(comparisons) == reader.stats.shadowed_reads


def test_extract_hit_ids_and_overlap_helpers():
    assert extract_hit_ids({"hits": {"hits": [{"_id": "1"}, {"_id": "2"}]}}) == ["1", "2"]
    assert extract_hit_ids({"hits": [{"id": "a"}, {"id": "b"}]}) == ["a", "b"]
    assert extract_hit_ids({"results": [{"doc_id": "x"}]}) == ["x"]
    assert extract_hit_ids({"rows": [{"id": 42}]}) == ["42"]
    assert compute_top_k_overlap(["a", "b"], ["b", "c"], k=2) == pytest.approx(0.5)
    assert compute_top_k_overlap([], [], k=5) == 1.0
