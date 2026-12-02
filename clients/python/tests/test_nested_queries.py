"""OpenSearch `nested` queries as a `nested` filter (#717)."""

import pytest

from kosha_client import KoshaClient
from kosha_client.client import IndexOps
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


def test_nested_and_reverse_nested_aggregations():
    aggs = {"authors": {"nested": {"path": "authors"}, "aggs": {
        "names": {"terms": {"field": "authors.name"}, "aggs": {"docs": {"reverse_nested": {}}}},
        "top": {"max": {"field": "authors.score"}},
    }}}
    assert KoshaClient._translate_aggs(aggs, parent=None) == {"authors": {
        "nested": {"path": "authors"},
        "aggs": {
            "names": {"terms": {"field": "authors.name"}, "aggs": {"docs": {"reverse_nested": {}}}},
            "top": {"max": {"field": "authors.score"}},
        },
    }}


@pytest.mark.parametrize("aggs", [
    {"r": {"reverse_nested": {}}},
    {"t": {"terms": {"field": "x"}, "aggs": {"r": {"reverse_nested": {}}}}},
    {"n": {"nested": {"path": "a"}, "aggs": {"r": {"reverse_nested": {"path": "a"}}}}},
    {"n": {"nested": {"path": "a"}, "aggs": {"h": {"top_hits": {}}}}},
    {"t": {"terms": {"field": "x"}, "aggs": {"n": {"nested": {"path": "a"}}}}},
])
def test_nested_aggregations_refuse_what_they_cannot_honour(aggs):
    with pytest.raises(KoshaRequestError):
        KoshaClient._translate_aggs(aggs, parent=None)


def test_nested_and_object_mappings_become_keyword_fields():
    schema = IndexOps._schema_from_mappings({"properties": {
        "authors": {"type": "nested", "properties": {"name": {"type": "keyword"}}},
        "owner": {"properties": {"org": {"type": "keyword"}}},
        "title": {"type": "text"},
    }})
    keyword = {"type": "FIELD_TYPE_KEYWORD", "indexed": True, "stored": True}
    assert schema["fields"]["authors"] == keyword
    assert schema["fields"]["owner"] == keyword
    assert schema["fields"]["title"]["type"] == "FIELD_TYPE_TEXT"
