"""Replay harness (#732): adapter mapping, comparison, fixture drift."""

from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "turbopuffer_replay"))
import adapter  # noqa: E402
import make_fixtures  # noqa: E402
import replay  # noqa: E402


def test_filters_map_to_kosha_clauses():
    f = ["And", [["tier", "Eq", "gold"], ["Not", ["price", "Gte", 10]],
                 ["body", "ContainsAnyToken", "Jade onyx"],
                 ["Or", [["category", "In", ["a", "b"]], ["body", "ContainsTokenSequence", ["new", "york"]]]]]]
    assert adapter.filter_clause(f) == {"bool": {"must": [
        {"term": {"tier": "gold"}},
        {"bool": {"must_not": [{"range": {"price": {"gte": "10"}}}]}},
        {"contains_tokens": {"field": "body", "tokens": ["jade", "onyx"], "mode": "any"}},
        {"bool": {"should": [
            {"terms": {"category": ["a", "b"]}},
            {"contains_token_sequence": {"field": "body", "tokens": ["new", "york"]}},
        ], "minimum_should_match": 1}},
    ]}}


def test_composite_rank_by_maps_weights_and_filters():
    q = {"rank_by": ["Sum", [["Product", [2, ["title", "BM25", "breach"]]],
                             ["body", "BM25", "breach"],
                             ["Product", [0.5, ["tier", "Eq", "gold"]]]]], "top_k": 5}
    body = adapter.search_body(q)
    assert body["rank_by"] == {"sum": [
        {"bm25": {"field": "title", "query": "breach"}, "weight": 2.0},
        {"bm25": {"field": "body", "query": "breach"}},
        {"filter": {"term": {"tier": "gold"}}, "weight": 0.5},
    ]}
    assert body["max_results"] == 5
    assert adapter.primitive(q) == "composite_rank"


def test_knn_count_and_group_bodies():
    knn = adapter.search_body({"rank_by": ["v", "ANN", [1.0, 0.0]], "top_k": 3,
                               "filters": ["tier", "Eq", "gold"]})
    assert knn["knn"]["filter"] == {"term": {"tier": "gold"}} and "filter" not in knn
    group = adapter.search_body({"aggregate_by": {"n": ["Count"]}, "group_by": ["tier"]})
    assert group["aggs"]["groups"]["terms"]["field"] == "tier"
    assert group["exact_total_hits"] is True


def test_conditions_and_writes():
    assert adapter.condition(["version", "Lt", ["$ref_new", "version"]]) == {
        "field": "version", "op": "lt", "ref": "new"}
    assert adapter.condition(["id", "Eq", None]) == {"not_exists": True}
    reqs = adapter.write_requests(
        {"upsert_rows": [{"id": 1, "price": 3, "v": [0.5, 1]}], "deletes": [2]},
        {"price": "Integer", "v": "Vector"},
    )
    assert reqs[0] == ("documents", {"documents": [{"id": "1", "fields": [
        {"name": "id", "field_type": "Keyword", "value": "1"},
        {"name": "price", "field_type": "Integer", "value": "3"},
        {"name": "v", "field_type": "Vector", "value": "[0.5,1.0]"}]}]})
    assert reqs[1] == ("delete", {"filter": {"terms": {"id": ["2"]}}})


def test_ranked_comparison_tolerates_recorded_ties_only():
    exp = [{"id": "a", "$score": 2.0}, {"id": "b", "$score": 1.0}, {"id": "c", "$score": 1.0}]
    assert replay.ranked_mismatch(exp, [{"id": "a"}, {"id": "c"}, {"id": "b"}]) is None
    assert replay.ranked_mismatch(exp, [{"id": "b"}, {"id": "a"}, {"id": "c"}]) is not None
    # A cut-off tie group may be filled by other ids tied in Kosha too.
    got = [{"id": "a", "score": 3}, {"id": "c", "score": 1}, {"id": "d", "score": 1}]
    assert replay.ranked_mismatch(exp, got) is None
    near = [{"id": "a", "$score": 2.0}, {"id": "b", "$score": 1.995}]
    assert replay.ranked_mismatch(near, [{"id": "b"}, {"id": "a"}]) is not None
    assert replay.ranked_mismatch(near, [{"id": "b"}, {"id": "a"}], tolerance=0.01) is None


def test_knn_recall_is_tie_tolerant():
    exp = [{"id": str(i), "$dist": 0.1 * i} for i in range(9)] + [{"id": "9", "$dist": 0.8}]
    exp[8]["$dist"] = 0.8
    got = [{"id": str(i)} for i in range(8)] + [{"id": "8"}, {"id": "x"}]
    assert replay.knn_recall(exp, got) == 1.0
    assert replay.knn_recall(exp, [{"id": str(i)} for i in range(5)]) == 0.5


def test_replay_reports_by_primitive_with_a_fake_kosha():
    records, schema = make_fixtures.build()
    state: dict = {}
    for r in records:
        if r["kind"] == "write":
            make_fixtures.apply_write(state, r["request"])

    def kosha_answer(query):
        tp = make_fixtures.answer(state, query)
        if "rows" in tp:
            return {"results": [{"doc_id": row["id"], "score": row.get("$score", 0)}
                                for row in tp["rows"]], "total_hits": len(tp["rows"])}
        if "aggregations" in tp:
            return {"results": [], "total_hits": next(iter(tp["aggregations"].values()))}
        name = next(iter(query["aggregate_by"]))
        attr = query["group_by"][0]
        return {"results": [], "total_hits": 0, "aggregations": {"groups": {"buckets": [
            {"key": g[attr], "doc_count": g[name]} for g in tp["aggregation_groups"]]}}}

    queries = [q for r in records if r["kind"] == "query" for q in [r["request"]]]
    batch = [r for r in records if r["kind"] == "multi_query"][0]["request"]["queries"]
    by_body = {}
    for q in queries + batch:
        by_body[repr(adapter.search_body(q))] = q
    calls = []

    def transport(path, body):
        calls.append(path)
        if path.endswith("/msearch"):
            return 200, {"responses": [{"status": 200, "result": kosha_answer(by_body[repr(b)])}
                                       for b in body["queries"]]}
        if path.endswith("/search"):
            return 200, kosha_answer(by_body[repr(body)])
        if path.endswith("/documents") and "condition" in body:
            return 200, {"results": [{"status": s} for s in _statuses(records, body)]}
        return 200, {}

    report = replay.replay(records, transport, schema)
    assert report.passed(), report.as_json()
    assert report.knn_recall == 1.0
    assert {"bm25", "composite_rank", "token_filter", "filter_order", "knn", "count",
            "group_count", "msearch", "write"} <= set(report.primitives)
    assert sum(p.endswith("/flush") for p in calls) == 1

    def broken(path, body):
        status, resp = transport(path, body)
        if path.endswith("/search") and resp.get("results"):
            resp["results"] = resp["results"][::-1]
        return status, resp

    bad = replay.replay(records, broken, schema)
    assert not bad.passed()
    assert bad.primitives["bm25"].mismatches > 0


def _statuses(records, body):
    for r in records:
        if r["kind"] == "write" and r["request"].get("upsert_condition") is not None:
            ids = [d["id"] for d in body["documents"]]
            if ids == [str(row["id"]) for row in r["request"]["upsert_rows"]]:
                return r["response"]["statuses"]
    raise AssertionError("unrecorded conditional write")


def test_fixtures_are_current():
    assert make_fixtures.main(["--check"]) == 0
