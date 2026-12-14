"""Native SDK facade (kosha_client.Kosha / AsyncKosha), offline."""

from __future__ import annotations

import asyncio
import json
import math
import pathlib
from datetime import date

import pytest

from kosha_client import AsyncKosha, F, Kosha, KoshaConfigError, KoshaRequestError, Namespace
from kosha_client import documents as D
from kosha_client.sdk import AsyncNamespace

FIXTURES = pathlib.Path(__file__).resolve().parents[2] / "conformance" / "sdk"
DOCS = json.loads((FIXTURES / "documents.json").read_text())
RESULTS = json.loads((FIXTURES / "results.json").read_text())


def _sorted(fields):
    return sorted([f["name"], f["field_type"], f["value"]] for f in fields)


@pytest.mark.parametrize("case", DOCS["encode"], ids=lambda c: c["name"])
def test_fixture_encode(case):
    wire = D.encode_document(case["document"], D.normalize_types(case.get("types")), partial=case.get("partial", False))
    assert wire["id"] == str(case["document"]["id"])
    assert _sorted(wire["fields"]) == sorted(case["fields"])


@pytest.mark.parametrize("case", DOCS["encode_errors"], ids=lambda c: c["name"])
def test_fixture_encode_errors(case):
    with pytest.raises(KoshaConfigError):
        D.encode_document(case["document"], D.normalize_types(case.get("types")), partial=case.get("partial", False))


@pytest.mark.parametrize("case", DOCS["decode"], ids=lambda c: c["name"])
def test_fixture_decode(case):
    fields = [{"name": n, "field_type": t, "value": v} for n, t, v in case["fields"]]
    assert D.decode_fields(case["doc_id"], fields) == case["document"]


@pytest.mark.parametrize("case", RESULTS["cases"], ids=lambda c: c["name"])
def test_fixture_results(case):
    assert D.decode_search(case["wire"]) == case["result"]


def test_python_only_values():
    assert D.encode_value("d", date(2024, 1, 2))["field_type"] == "Date"
    for bad in (object(), {1, 2}, b"bytes", math.nan, [math.inf] * 8):
        with pytest.raises(KoshaConfigError):
            D.encode_value("x", bad)


class FakeTransport:
    def __init__(self, responses=None):
        self.calls = []
        self.responses = responses or {}

    def request(self, method, path, body=None, **kw):
        self.calls.append((method, path, body))
        action = path.rsplit("/", 1)[-1]
        r = self.responses.get(action, {})
        if isinstance(r, Exception):
            raise r
        return r(body) if callable(r) else r


def client(responses=None) -> tuple[Kosha, FakeTransport]:
    k = Kosha("http://kosha.test", api_key="sk")
    t = FakeTransport(responses)
    k._t = t
    return k, t


def test_env_precedence(monkeypatch):
    monkeypatch.setenv("KOSHA_HOST", "http://from-env:9")
    assert Kosha().host == "http://from-env:9"
    assert Kosha("http://explicit:1").host == "http://explicit:1"
    with pytest.raises(KoshaConfigError):
        Kosha("localhost:8080")
    with pytest.raises(TypeError):
        Kosha(bogus=1)  # type: ignore[call-arg]
    with pytest.raises(KoshaConfigError):
        Kosha(consistency="sometimes")


def test_handles_are_immutable_and_share_types():
    k, _ = client()
    ns = k.namespace("docs", types={"status": "keyword"})
    assert isinstance(ns, Namespace)
    with pytest.raises(AttributeError):
        ns.name = "other"  # type: ignore[misc]
    ns2 = ns.with_options(types={"at": "date"})
    assert ns.types == {"status": "Keyword"} and ns2.types == {"status": "Keyword", "at": "Date"}
    with pytest.raises(KoshaConfigError):
        k.namespace("")


def test_upsert_update_send_one_document_model():
    k, t = client({"documents": {"indexed_count": 2}, "replace": {"indexed_count": 1}})
    ns = k.namespace("docs")
    assert ns.upsert([{"id": "1", "t": "a"}, {"id": 2, "t": "b"}]) == {"written": 2}
    assert ns.update({"id": "1", "t": "c"}) == {"written": 1}
    (m1, p1, b1), (m2, p2, b2) = t.calls
    assert (m1, p1, m2, p2) == ("POST", "v1/namespaces/docs/documents", "POST", "v1/namespaces/docs/replace")
    assert [d["id"] for d in b1["documents"]] == ["1", "2"]
    with pytest.raises(KoshaConfigError):
        ns.upsert([{"id": "1", "bad": object()}])
    assert len(t.calls) == 2  # nothing sent for an invalid document


def test_search_body_and_result():
    wire = RESULTS["cases"][0]["wire"]
    k, t = client({"search": wire})
    ns = k.namespace("docs", consistency="eventual")
    r = ns.search("indemnity", filter=F.all_of(F.eq("status", "open"), F.range_("year", gte=2020)), select=["title"], limit=5, offset=5, sort="-year", highlight=["title"], fields=["title^2"])
    body = t.calls[0][2]
    assert body == {
        "query_text": "indemnity", "max_results": 5, "from": 5,
        "filter": {"bool": {"must": [{"term": {"status": "open"}}, {"range": {"year": {"gte": "2020"}}}]}},
        "fields": ["title^2"], "source_includes": ["title"], "sort": [{"year": {"order": "desc"}}],
        "highlight": {"fields": {"title": {}}}, "consistency": "eventual",
    }
    assert r == RESULTS["cases"][0]["result"]
    with pytest.raises(TypeError):
        ns.search("x", size=3)
    with pytest.raises(KoshaConfigError):
        ns.search("x", rerank={"provider": "cohere", "bogus": 1})


def test_filter_only_search_matches_all_and_numbers_are_strings():
    k, t = client({"search": {"results": []}})
    k.namespace("d").search()
    assert t.calls[0][2]["filter"] == {"match_all": {}}
    k.namespace("d").search(filter={"range": {"year": {"gte": 2020}}, "term": {"n": 3}})
    assert t.calls[1][2]["filter"] == {"range": {"year": {"gte": "2020"}}, "term": {"n": "3"}}


def test_semantic_and_hybrid_need_explicit_inputs():
    k, t = client({"search": {"results": []}})
    ns = k.namespace("d")
    with pytest.raises(KoshaConfigError):
        ns.semantic_search("emb")
    with pytest.raises(KoshaConfigError):
        ns.semantic_search("emb", text="a", vector=[1.0])
    ns.semantic_search("emb", vector=[1, 2], k=3, filter=F.eq("a", 1))
    assert t.calls[0][2] == {"query_text": "", "max_results": 3, "mode": "semantic", "knn": {"field": "emb", "k": 3, "vector": [1.0, 2.0], "filter": {"term": {"a": "1"}}}}
    ns.hybrid_search("indemnity", "emb", rank_constant=60, limit=4)
    b = t.calls[1][2]
    assert b["mode"] == "hybrid" and b["knn"]["query_text"] == "indemnity" and b["rank"] == {"rrf": {"rank_constant": 60}}


def test_count_aggregate_get_delete_branch():
    def search(body):
        if body.get("search_after"):
            return {"results": [{"doc_id": "a", "fields": [{"name": "t", "field_type": "Text", "value": "x"}]}]}
        return {"results": [], "total_hits": 10000, "total_hits_relation": "gte", "aggregations": {"a": {"value": 1}}}

    k, t = client({"search": search, "delete": {"deleted": 2}, "branch": {"name": "b"}, "branches": {"branches": [{"name": "b"}]}})
    ns = k.namespace("d")
    assert ns.count(exact=False) == {"count": 10000, "exact": False, "diagnostics": {}}
    assert t.calls[-1][2]["max_results"] == 0 and t.calls[-1][2]["exact_total_hits"] is False
    assert ns.aggregate({"a": F.metric("max", "year")})["aggregations"] == {"a": {"value": 1}}
    assert ns.get("a") == {"id": "a", "t": "x"}
    assert t.calls[-1][2]["search_after"] == ["a\x00"]
    assert ns.get("b") is None
    assert ns.delete(["1", 2]) == {"deleted": 2}
    assert t.calls[-1][2] == {"filter": {"terms": {"id": ["1", "2"]}}}
    with pytest.raises(KoshaConfigError):
        ns.delete_where({})
    b = ns.create_branch("b")
    assert b.name == "b" and ns.list_branches() == [{"name": "b"}]
    b.delete_branch()
    assert t.calls[-1][:2] == ("DELETE", "v1/namespaces/b/branch")


def test_flush_reaches_the_server():
    k, t = client({"flush": {"status": "flushed"}})
    assert k.namespace("d").flush() == {"status": "flushed"}
    assert t.calls == [("POST", "v1/namespaces/d/flush", {})]


def test_create_is_repeatable():
    k, t = client({"namespaces": KoshaRequestError(409, "exists", {"code": "already_exists"})})
    assert k.namespace("d").create() == {"namespace": "d", "created": False}
    with pytest.raises(KoshaRequestError):
        k.namespace("d").create(exist_ok=False)


def test_search_many_is_ordered_bounded_and_isolates_failures():
    def search(body):
        if body["query_text"] == "boom":
            raise KoshaRequestError(500, "boom")
        return {"results": [{"doc_id": body["query_text"], "fields": []}]}

    k, _ = client({"search": search})
    out = k.namespace("d").search_many(["a", {"text": "boom"}, {"text": "c", "limit": 1}], concurrency=2)
    assert [o["index"] for o in out] == [0, 1, 2]
    assert out[0]["result"]["hits"][0]["id"] == "a" and not out[1]["ok"] and out[2]["ok"]
    with pytest.raises(KoshaConfigError):
        k.namespace("d").search_many(["a"], concurrency=1000)
    with pytest.raises(KoshaConfigError):
        k.namespace("d").search_many([{"text": "a", "size": 3}])


def test_search_many_takes_operator_and_highlight_tags():
    bodies = []
    k, _ = client({"search": lambda body: bodies.append(body) or {"results": []}})
    out = k.namespace("d").search_many(
        [{"text": "a b", "operator": "or", "highlight": ["t"], "highlight_tags": ("[", "]")}]
    )
    assert out[0]["ok"], out
    assert bodies[0]["operator"] == "or" and bodies[0]["highlight"]["pre_tags"] == ["["]


def test_iterate_pages_and_rejects_unsupported_modes():
    pages = [[{"doc_id": "1", "fields": []}, {"doc_id": "2", "fields": []}], [{"doc_id": "3", "fields": []}]]

    def search(body):
        return {"results": pages.pop(0)}

    k, t = client({"search": search})
    assert [h["id"] for h in k.namespace("d").iterate("x", page_size=2, sort="-year")] == ["1", "2", "3"]
    with pytest.raises(KoshaConfigError):
        list(k.namespace("d").iterate("x", offset=3))


def test_bulk_upsert_uses_the_same_document_model():
    k, t = client({"documents": lambda b: {"indexed_count": len(b["documents"])}})
    report = k.namespace("d").bulk_upsert(({"id": str(i), "n": i} for i in range(5)), max_docs_per_batch=2, concurrency=1)
    assert report["indexed"] == 5 and report["batches"] == 3
    assert all(f in t.calls[0][2]["documents"][0] for f in ("id", "fields"))


class FakeAsyncTransport(FakeTransport):
    is_closed = False

    async def request(self, method, path, body=None, **kw):  # type: ignore[override]
        await asyncio.sleep(0)
        return FakeTransport.request(self, method, path, body)

    async def aclose(self):
        self.is_closed = True


def test_async_matches_sync():
    async def main():
        def search(body):
            if body["query_text"] == "slow":
                raise KoshaRequestError(503, "x")
            return RESULTS["cases"][1]["wire"]

        async with AsyncKosha("http://kosha.test", api_key="sk") as kosha:
            t = FakeAsyncTransport({"search": search, "documents": {"indexed_count": 1}})
            kosha._t = t
            ns = kosha.namespace("d")
            assert isinstance(ns, AsyncNamespace)
            assert await ns.upsert({"id": "1", "t": "x"}) == {"written": 1}
            assert await ns.search("q") == RESULTS["cases"][1]["result"]
            out = await ns.search_many(["a", "slow"], concurrency=1)
            assert out[0]["ok"] and not out[1]["ok"]
            assert (await ns.count())["exact"] is True
        assert t.is_closed

    asyncio.run(main())


def test_operator_highlight_tags_and_natural_language_schema():
    from kosha_client import NATURAL_LANGUAGE_SCHEMA

    k, t = client({"search": {"results": []}})
    k.namespace("mem").search("what does the user prefer?", operator="or", highlight=["text"], highlight_tags=("<mark>", "</mark>"))
    body = t.calls[0][2]
    assert body["operator"] == "or"
    assert body["highlight"] == {"fields": {"text": {}}, "pre_tags": ["<mark>"], "post_tags": ["</mark>"]}
    k.namespace("mem").search("x")
    assert "operator" not in t.calls[1][2]
    with pytest.raises(KoshaConfigError):
        k.namespace("mem").search("x", operator="any")
    with pytest.raises(KoshaConfigError):
        k.namespace("mem").search("x", highlight_tags=("<b>", "</b>"))
    assert NATURAL_LANGUAGE_SCHEMA == {"default_analyzer": ["standard", "stop", "stem"], "default_operator": "or"}


def test_whoami_embedding_models_and_namespace_details():
    k, t = client({
        "whoami": {"tenant": "acme", "key": {"masked": "sk-abc…wxyz"}, "scopes": ["read"]},
        "embedding-models": {"models": [{"model": "*", "provider": "mock", "distance_metric": "cosine"}]},
        "namespaces": {"namespaces": [{"name": "a", "documents": 3, "segments": 1, "manifest_version": 7}]},
    })
    assert k.whoami()["tenant"] == "acme"
    assert k.list_embedding_models() == [{"model": "*", "provider": "mock", "distance_metric": "cosine"}]
    assert k.list_namespaces() == ["a"]
    assert k.list_namespaces(details=True) == [{"name": "a", "documents": 3, "segments": 1, "manifest_version": 7}]
    assert [c[1] for c in t.calls[:2]] == ["v1/whoami", "v1/embedding-models"]


def test_synonym_set_crud_methods():
    k, t = client({
        "dishes": {"name": "dishes", "rules": ["kottu roti, koththu"], "rule_count": 1, "revision": "sha256:abc", "updated_at_ms": 1},
        "synonyms?limit=50&after=a&prefix=d": {"synonyms": [{"name": "dishes", "rule_count": 1}], "has_more": False},
    })
    put_res = k.put_synonym_set("dishes", ["kottu roti, koththu"])
    assert put_res["name"] == "dishes"
    get_res = k.get_synonym_set("dishes")
    assert get_res["rule_count"] == 1
    list_res = k.list_synonym_sets(limit=50, prefix="d", after="a")
    assert list_res["has_more"] is False
    k.delete_synonym_set("dishes")
    assert [(m, p) for m, p, _ in t.calls] == [
        ("PUT", "v1/synonyms/dishes"),
        ("GET", "v1/synonyms/dishes"),
        ("GET", "v1/synonyms?limit=50&after=a&prefix=d"),
        ("DELETE", "v1/synonyms/dishes"),
    ]
    assert t.calls[0][2] == {"rules": ["kottu roti, koththu"]}


def test_conditional_upsert_update_and_versioned_delete():
    cond = {"field": "version", "op": "lt", "ref": "new"}
    k, t = client({
        "documents": {"indexed_count": 1, "results": [{"id": "1", "status": "unchanged"}]},
        "replace": {"indexed_count": 1, "results": [{"id": "1", "status": "applied"}]},
        "delete": {"deleted": 1, "results": [{"id": "1", "status": "applied"}]},
    })
    ns = k.namespace("orders")

    up = ns.upsert([{"id": "1", "version": 5, "title": "a"}], condition=cond)
    assert up == {"written": 1, "results": [{"id": "1", "status": "unchanged"}]}
    assert t.calls[-1][2]["condition"] == cond

    upd = ns.update([{"id": "1", "version": 6, "title": "b"}], condition=cond)
    assert upd == {"written": 1, "results": [{"id": "1", "status": "applied"}]}
    assert t.calls[-1][2]["condition"] == cond

    d1 = ns.delete(["1", 2], versions={"1": 7, 2: 8}, condition=cond)
    assert d1 == {"deleted": 1, "results": [{"id": "1", "status": "applied"}]}
    assert t.calls[-1][2] == {
        "ids": ["1", "2"],
        "versions": {"1": 7, "2": 8},
        "condition": cond,
    }

    d2 = ns.delete(items=[{"id": 1, "version": 9}], condition=cond)
    assert d2["results"] == [{"id": "1", "status": "applied"}]
    assert t.calls[-1][2] == {
        "items": [{"id": "1", "version": 9}],
        "condition": cond,
    }

    with pytest.raises(KoshaConfigError):
        ns.delete(["1"], condition=cond)
    with pytest.raises(KoshaConfigError):
        ns.delete(["1"], versions={"1": 1})
    with pytest.raises(KoshaConfigError):
        ns.delete(items=[{"id": "1", "version": 1}])
    with pytest.raises(KoshaConfigError):
        ns.delete(["1"], items=[{"id": "1", "version": 1}], condition=cond)
    with pytest.raises(KoshaConfigError):
        ns.delete()

    class AsyncFakeTransport(FakeTransport):
        async def request(self, method, path, body=None, **kw):  # type: ignore[override]
            return super().request(method, path, body, **kw)

    async def run_async() -> None:
        ak = AsyncKosha("http://kosha.test", api_key="sk")
        at = AsyncFakeTransport({
            "documents": {"indexed_count": 1, "results": [{"id": "1", "status": "applied"}]},
            "delete": {"deleted": 1, "results": [{"id": "1", "status": "unchanged"}]},
        })
        ak._t = at
        ans = ak.namespace("orders")
        r1 = await ans.upsert([{"id": "1", "version": 5}], condition=cond)
        assert r1["results"] == [{"id": "1", "status": "applied"}]
        r2 = await ans.delete(items=[{"id": "1", "version": 5}], condition=cond)
        assert r2["results"] == [{"id": "1", "status": "unchanged"}]
        assert at.calls[-1][2] == {"items": [{"id": "1", "version": 5}], "condition": cond}

    asyncio.run(run_async())
