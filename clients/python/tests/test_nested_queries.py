"""OpenSearch `nested` queries as a `nested` filter (#717)."""

import pytest

from kosha_client import KoshaClient
from kosha_client.transport import KoshaRequestError


def test_nested_translates_inner_query():
    got = KoshaClient._to_filter({"nested": {
        "path": "authors",
        "score_mode": "max",
        "query": {"bool": {"must": [
            {"term": {"authors.name": "Ada"}},
            {"range": {"authors.score": {"gte": 4}}},
        ]}},
    }})
    assert got == {"nested": {"path": "authors", "query": {"bool": {"must": [
        {"term": {"authors.name": "Ada"}},
        {"range": {"authors.score": {"gte": "4"}}},
    ]}}}}


def test_nested_inside_bool_and_as_query():
    plan, _ = KoshaClient._translate_search({"query": {"bool": {"filter": [
        {"nested": {"path": "a", "query": {"term": {"a.x": "1"}}}},
    ]}}})
    assert plan["filter"] == {"bool": {"must": [
        {"nested": {"path": "a", "query": {"term": {"a.x": "1"}}}},
    ]}}


@pytest.mark.parametrize("spec", [
    {"path": "a"},
    {"query": {"match_all": {}}},
    {"path": "a", "query": {"match_all": {}}, "inner_hits": {}},
    {"path": "a", "query": {"match_all": {}}, "score_mode": "median"},
])
def test_nested_refuses_what_it_cannot_honour(spec):
    with pytest.raises(KoshaRequestError):
        KoshaClient._to_filter({"nested": spec})
