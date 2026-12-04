"""OpenSearch span_* and intervals queries as a `spans` filter (#716)."""

import pytest

from kosha_client import KoshaClient
from kosha_client.transport import KoshaRequestError


def spans(query):
    return KoshaClient._to_filter(query)["spans"]


def test_span_near_with_nested_or_and_multi_terms():
    got = spans({"span_near": {
        "clauses": [
            {"span_term": {"body": {"value": "breach"}}},
            {"span_or": {"clauses": [
                {"span_multi": {"match": {"prefix": {"body": {"value": "contract"}}}}},
                {"span_multi": {"match": {"wildcard": {"body": "agree*t"}}}},
            ]}},
        ],
        "slop": 3,
    }})
    assert got == {"field": "body", "query": {"near": {
        "clauses": [
            {"term": "breach"},
            {"or": [{"prefix": {"value": "contract"}}, {"wildcard": {"value": "agree*t"}}]},
        ],
        "slop": 3,
        "in_order": True,
    }}}


def test_span_not_dist_and_span_first():
    assert spans({"span_not": {
        "include": {"span_term": {"body": "a"}}, "exclude": {"span_term": {"body": "b"}}, "dist": 2,
    }})["query"] == {"not": {"include": {"term": "a"}, "exclude": {"term": "b"}, "pre": 2, "post": 2}}
    assert spans({"span_not": {
        "include": {"span_term": {"body": "a"}}, "exclude": {"span_term": {"body": "b"}}, "pre": -1,
    }})["query"] == {"not": {"include": {"term": "a"}, "exclude": {"term": "b"}, "pre": -1}}
    assert spans({"span_first": {"match": {"span_term": {"body": "a"}}, "end": 3}})["query"] == {
        "first": {"query": {"term": "a"}, "end": 3}
    }


def test_intervals_rules():
    got = spans({"intervals": {"body": {"all_of": {
        "ordered": True,
        "max_gaps": 2,
        "intervals": [
            {"match": {"query": "data breach", "max_gaps": 0, "ordered": True}},
            {"any_of": {"intervals": [{"wildcard": {"pattern": "Contr*"}}, {"prefix": {"prefix": "agree"}}]}},
        ],
    }}}})
    assert got["query"] == {"near": {"clauses": [
        {"match": {"text": "data breach", "slop": 0, "ordered": True}},
        {"or": [
            {"wildcard": {"value": "Contr*", "normalize": True}},
            {"prefix": {"value": "agree", "normalize": True}},
        ]},
    ], "slop": 2, "in_order": True}}
    # OpenSearch's defaults: unordered, any gap.
    assert spans({"intervals": {"body": {"match": {"query": "x y"}}}})["query"] == {
        "match": {"text": "x y"}
    }


@pytest.mark.parametrize("query", [
    {"span_near": {"clauses": [{"span_term": {"a": "x"}}, {"span_term": {"b": "y"}}]}},
    {"span_near": {"clauses": []}},
    {"span_multi": {"match": {"fuzzy": {"body": "x"}}}},
    {"span_containing": {"big": {}, "little": {}}},
    {"intervals": {"body": {"fuzzy": {"term": "x"}}}},
    {"intervals": {"body": {"match": {"query": "x", "filter": {"not_containing": {}}}}}},
])
def test_unsupported_span_shapes_are_refused(query):
    with pytest.raises(KoshaRequestError):
        KoshaClient._to_filter(query)


def test_a_scored_span_query_ranks_by_its_terms():
    body, _ = KoshaClient._translate_search({"query": {"span_near": {
        "clauses": [{"span_term": {"body": "breach"}}, {"span_term": {"body": "contract"}}],
        "slop": 1, "boost": 2,
    }}})
    assert body["filter"]["spans"]["field"] == "body"
    assert {"bm25": {"field": "body", "query": "breach contract"}, "weight": 2.0} in body["rank_by"]["sum"]
