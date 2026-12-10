"""Tests for kosha_client.compat.turbopuffer (#964)."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pytest

from kosha_client.compat import Serializer, Transport
from kosha_client.compat import turbopuffer as tpuf
from kosha_client.compat.turbopuffer import (
    TurbopufferClient,
    Unsupported,
    columns_to_rows,
    condition,
    document,
    filter_clause,
    primitive,
    query_response,
    search_body,
    write_requests,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
REPLAY_DIR = REPO_ROOT / "scripts" / "turbopuffer_replay"
FIXTURES_DIR = REPLAY_DIR / "fixtures"


def test_opensearch_compat_package_exports_preserved():
    t = Transport()
    assert isinstance(t.serializer, Serializer)
    assert t.serializer.dumps({"a": 1}) == '{"a": 1}'


def test_filters_and_unsupported_operators():
    f = [
        "And",
        [
            ["tier", "Eq", "gold"],
            ["Not", ["price", "Gte", 10]],
            ["body", "ContainsAnyToken", "Jade onyx"],
            [
                "Or",
                [
                    ["category", "In", ["a", "b"]],
                    ["body", "ContainsTokenSequence", ["new", "york"]],
                ],
            ],
            ["status", "NotEq", "deleted"],
            ["tag", "NotIn", ["spam"]],
            ["body", "ContainsAllTokens", ["alpha", "beta"]],
        ],
    ]
    out = filter_clause(f)
    must = out["bool"]["must"]
    assert must[0] == {"term": {"tier": "gold"}}
    assert must[1] == {"bool": {"must_not": [{"range": {"price": {"gte": "10"}}}]}}
    assert must[2] == {"contains_tokens": {"field": "body", "tokens": ["jade", "onyx"], "mode": "any"}}
    assert must[4] == {"bool": {"must_not": [{"term": {"status": "deleted"}}]}}
    assert must[5] == {"bool": {"must_not": [{"terms": {"tag": ["spam"]}}]}}
    assert must[6] == {"contains_tokens": {"field": "body", "tokens": ["alpha", "beta"], "mode": "all"}}

    with pytest.raises(Unsupported):
        filter_clause(["title", "Glob", "*.txt"])
    with pytest.raises(Unsupported):
        filter_clause(["only_one"])


def test_columns_to_rows_and_columnar_writes():
    cols = {
        "id": [1, 2],
        "title": ["first", "second"],
        "price": [10, 20],
        "vector": [[0.1, 0.2], [0.3, 0.4]],
    }
    rows = columns_to_rows(cols)
    assert rows == [
        {"id": 1, "title": "first", "price": 10, "vector": [0.1, 0.2]},
        {"id": 2, "title": "second", "price": 20, "vector": [0.3, 0.4]},
    ]

    schema = {"title": "Text", "price": "Integer", "vector": "Vector"}
    reqs = write_requests(
        {
            "upsert_columns": cols,
            "upsert_condition": ["id", "Eq", None],
            "patch_columns": {"id": [1], "price": [15]},
            "patch_condition": ["price", "Lt", ["$ref_new", "price"]],
            "deletes": [99],
            "delete_by_filter": ["price", "Gt", 100],
        },
        schema,
    )
    assert [suffix for suffix, _ in reqs] == ["documents", "replace", "delete", "delete"]
    assert len(reqs[0][1]["documents"]) == 2
    assert reqs[0][1]["condition"] == {"not_exists": True}
    assert reqs[1][1]["documents"][0]["id"] == "1"
    assert reqs[1][1]["condition"] == {"field": "price", "op": "lt", "ref": "new"}
    assert reqs[2][1] == {"filter": {"terms": {"id": ["99"]}}}
    assert reqs[3][1] == {"filter": {"range": {"price": {"gt": "100"}}}}

    with pytest.raises(Unsupported):
        columns_to_rows({"id": [1, 2], "title": ["only_one"]})
    with pytest.raises(Unsupported):
        columns_to_rows({"title": ["no_id"]})


def test_include_attributes_and_vectors_projection():
    kosha_resp = {
        "results": [
            {
                "doc_id": "doc-1",
                "score": 2.5,
                "fields": [
                    {"name": "id", "field_type": "Keyword", "value": "doc-1"},
                    {"name": "title", "field_type": "Text", "value": "hello world"},
                    {"name": "price", "field_type": "Integer", "value": "42"},
                    {"name": "vector", "field_type": "Vector", "value": "[0.5,0.25]"},
                ],
            }
        ],
        "total_hits": 1,
    }

    # Default (no include_attributes): only id and $score.
    r_default = query_response({"rank_by": ["title", "BM25", "hello"]}, kosha_resp)
    assert r_default == {"rows": [{"id": "doc-1", "$score": 2.5}]}

    # include_attributes=True: all non-vector attributes decoded.
    r_all = query_response(
        {"rank_by": ["title", "BM25", "hello"], "include_attributes": True}, kosha_resp
    )
    assert r_all == {"rows": [{"id": "doc-1", "$score": 2.5, "title": "hello world", "price": 42}]}

    # include_attributes=["price"]: only selected attribute.
    r_sel = query_response(
        {"rank_by": ["title", "BM25", "hello"], "include_attributes": ["price"]}, kosha_resp
    )
    assert r_sel == {"rows": [{"id": "doc-1", "$score": 2.5, "price": 42}]}

    # include_vectors=True: includes decoded vector.
    r_vec = query_response(
        {"rank_by": ["vector", "ANN", [0.5, 0.25]], "include_vectors": True}, kosha_resp
    )
    assert r_vec == {"rows": [{"id": "doc-1", "$score": 2.5, "vector": [0.5, 0.25]}]}


def test_fail_fast_on_unmapped_constructs():
    with pytest.raises(Unsupported):
        search_body({"rank_by": ["title", "BM25", "x"], "consistency": {"level": "strong"}})
    with pytest.raises(Unsupported):
        search_body({"aggregate_by": {"avg_price": ["Avg", "price"]}})
    with pytest.raises(Unsupported):
        search_body({"aggregate_by": {"n": ["Count"]}, "group_by": ["a", "b"]})
    with pytest.raises(Unsupported):
        search_body({})
    with pytest.raises(Unsupported):
        search_body({"rank_by": ["title", "BM25", "x"], "include_attributes": 123})
    with pytest.raises(Unsupported):
        write_requests({"copy_from_namespace": "other"})
    with pytest.raises(Unsupported):
        write_requests({"distance_metric": "euclidean_squared"})
    with pytest.raises(Unsupported):
        condition(["version", "Gt", ["$ref_new", "version"]])
    with pytest.raises(Unsupported):
        document({"id": "1", "unknown_col": "v"}, {"title": "Text"})


def test_client_methods_write_query_multi_query_hint_cache_warm():
    calls: list[tuple[str, str, Any]] = []

    def fake_transport(method: str, path: str, body: dict | None) -> tuple[int, Any]:
        calls.append((method, path, body))
        if path == "/v1/namespaces":
            return 200, {"namespaces": [{"name": "prod-a"}, {"name": "staging-b"}]}
        if path.endswith("/documents"):
            return 200, {"indexed_count": len(body["documents"])}
        if path.endswith("/replace"):
            return 200, {"indexed_count": len(body["documents"])}
        if path.endswith("/delete"):
            return 200, {"deleted_count": 1}
        if path.endswith("/search"):
            return 200, {
                "results": [
                    {
                        "doc_id": "1",
                        "score": 1.25,
                        "fields": [{"name": "title", "field_type": "Text", "value": "alpha"}],
                    }
                ],
                "total_hits": 1,
            }
        if path.endswith("/msearch"):
            return 200, {
                "responses": [
                    {"status": 200, "result": {"results": [{"doc_id": "1", "score": 1.0}], "total_hits": 1}},
                    {"status": 200, "result": {"results": [], "total_hits": 7}},
                ]
            }
        if path.endswith("/hint_cache_warm"):
            return 200, {"status": "accepted"}
        return 200, {}

    client = TurbopufferClient(transport=fake_transport)
    assert client.namespaces(prefix="prod-") == {"namespaces": [{"id": "prod-a"}]}

    ns = client.namespace("prod-a", schema={"title": "Text"})
    w = ns.write(
        upsert_columns={"id": ["1"], "title": ["alpha"]},
        patch_rows=[{"id": "1", "title": "alpha-2"}],
        deletes=["2"],
    )
    assert w["rows_affected"] == 3

    q = ns.query(rank_by=["title", "BM25", "alpha"], top_k=5, include_attributes=["title"])
    assert q == {"rows": [{"id": "1", "$score": 1.25, "title": "alpha"}]}

    mq = ns.multi_query(
        [
            {"rank_by": ["title", "BM25", "alpha"], "top_k": 3},
            {"aggregate_by": {"n": ["Count"]}},
        ]
    )
    assert mq == {
        "results": [
            {"rows": [{"id": "1", "$score": 1.0}]},
            {"aggregations": {"n": 7}},
        ]
    }

    warm = ns.hint_cache_warm()
    assert warm == {"status": "accepted"}
    assert any(m == "POST" and p == "/v1/namespaces/prod-a/hint_cache_warm" for m, p, _ in calls)


def test_python_compat_passes_turbopuffer_replay_fixture_suite():
    """Run the existing scripts/turbopuffer_replay/fixtures/ suite through kosha_client.compat.turbopuffer."""
    sys.path.insert(0, str(REPLAY_DIR))
    import make_fixtures  # noqa: E402
    import replay  # noqa: E402

    records = [
        json.loads(line)
        for line in (FIXTURES_DIR / "recording.jsonl").read_text().splitlines()
        if line.strip()
    ]
    schema = json.loads((FIXTURES_DIR / "schema.json").read_text())

    # Build reference state from all write records using make_fixtures.
    state: dict[str, Any] = {}
    for rec in records:
        if rec["kind"] == "write":
            make_fixtures.apply_write(state, rec["request"])

    def kosha_answer(q: dict[str, Any]) -> dict[str, Any]:
        tp = make_fixtures.answer(state, q)
        if "rows" in tp:
            return {
                "results": [
                    {"doc_id": row["id"], "score": row.get("$score", 0)} for row in tp["rows"]
                ],
                "total_hits": len(tp["rows"]),
            }
        if "aggregations" in tp:
            return {"results": [], "total_hits": next(iter(tp["aggregations"].values()))}
        name = next(iter(q["aggregate_by"]))
        attr = q["group_by"][0]
        return {
            "results": [],
            "total_hits": 0,
            "aggregations": {
                "groups": {
                    "buckets": [
                        {"key": g[attr], "doc_count": g[name]}
                        for g in tp["aggregation_groups"]
                    ]
                }
            },
        }

    # Index all translated search bodies from the recording via kosha_client.compat.turbopuffer.
    by_body: dict[str, dict[str, Any]] = {}
    for rec in records:
        if rec["kind"] == "query":
            by_body[repr(tpuf.search_body(rec["request"]))] = rec["request"]
        elif rec["kind"] == "multi_query":
            for q in rec["request"]["queries"]:
                by_body[repr(tpuf.search_body(q))] = q

    def transport(method: str, path: str, body: dict | None) -> tuple[int, Any]:
        if path.endswith("/msearch"):
            return 200, {
                "responses": [
                    {"status": 200, "result": kosha_answer(by_body[repr(b)])}
                    for b in body["queries"]
                ]
            }
        if path.endswith("/search"):
            return 200, kosha_answer(by_body[repr(body)])
        if path.endswith("/documents") and body and "condition" in body:
            ids = [d["id"] for d in body["documents"]]
            for rec in records:
                if rec["kind"] == "write" and rec["request"].get("upsert_condition") is not None:
                    if ids == [str(row["id"]) for row in rec["request"]["upsert_rows"]]:
                        return 200, {
                            "indexed_count": len(ids),
                            "results": [{"status": s} for s in rec["response"]["statuses"]],
                        }
        return 200, {"indexed_count": 0}

    client = TurbopufferClient(transport=transport)
    report = replay.Report()
    for rec in records:
        ns = client.namespace(rec["namespace"], schema=schema)
        kind = rec["kind"]
        if kind == "write":
            wrep = report.of("write")
            wrep.calls += 1
            res = ns.write(**rec["request"])
            want = (rec.get("response") or {}).get("statuses")
            if want is not None:
                assert res["statuses"] == want
        elif kind == "query":
            q = rec["request"]
            got = ns.query(**q)
            pname = primitive(q)
            prep = report.of(pname)
            prep.calls += 1
            if pname in replay.RANKED:
                assert replay.ranked_mismatch(rec["response"]["rows"], got["rows"]) is None
            elif pname == "knn":
                report.knn_recalls.append(replay.knn_recall(rec["response"]["rows"], got["rows"]))
            elif pname == "count":
                assert got["aggregations"] == rec["response"]["aggregations"]
            elif pname == "group_count":
                attr = q["group_by"][0]
                agg = next(iter(q["aggregate_by"]))
                want_g = {str(r[attr]): r[agg] for r in rec["response"]["aggregation_groups"]}
                have_g = {str(r[attr]): r[agg] for r in got["aggregation_groups"]}
                assert have_g == want_g
        elif kind == "multi_query":
            mrep = report.of("msearch")
            mrep.calls += 1
            got_all = ns.multi_query(rec["request"]["queries"])
            assert len(got_all["results"]) == len(rec["response"]["results"])
            for sub_q, exp_r, got_r in zip(
                rec["request"]["queries"], rec["response"]["results"], got_all["results"]
            ):
                pname = primitive(sub_q)
                prep = report.of(pname)
                prep.calls += 1
                if pname in replay.RANKED:
                    assert replay.ranked_mismatch(exp_r["rows"], got_r["rows"]) is None
                elif pname == "knn":
                    report.knn_recalls.append(replay.knn_recall(exp_r["rows"], got_r["rows"]))
                elif pname == "count":
                    assert got_r["aggregations"] == exp_r["aggregations"]
                elif pname == "group_count":
                    attr = sub_q["group_by"][0]
                    agg = next(iter(sub_q["aggregate_by"]))
                    want_g = {str(r[attr]): r[agg] for r in exp_r["aggregation_groups"]}
                    have_g = {str(r[attr]): r[agg] for r in got_r["aggregation_groups"]}
                    assert have_g == want_g

    assert report.passed(), report.as_json()
    assert report.knn_recall == 1.0
    assert {
        "bm25",
        "composite_rank",
        "token_filter",
        "filter_order",
        "knn",
        "count",
        "group_count",
        "msearch",
        "write",
    } <= set(report.primitives)
