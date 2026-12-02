"""Multi-fields, custom analyzers and path_hierarchy in mappings (#721)."""

import pytest

from kosha_client import KoshaClient
from kosha_client.client import IndexOps
from kosha_client.transport import KoshaRequestError

SETTINGS = {
    "analysis": {
        "analyzer": {
            "folders": {"type": "custom", "tokenizer": "path_hierarchy", "filter": ["lowercase"]},
            "plain": {"type": "custom", "tokenizer": "whitespace", "filter": ["lowercase", "porter_stem"]},
        }
    }
}
MAPPINGS = {
    "properties": {
        "title": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
        "path": {"type": "text", "analyzer": "folders"},
        "body": {"type": "text", "analyzer": "plain"},
    }
}


def test_create_declares_keyword_multi_fields_and_resolves_custom_analyzers():
    fields = IndexOps._schema_from_mappings(MAPPINGS, SETTINGS)["fields"]
    assert fields["title.keyword"]["type"] == "FIELD_TYPE_KEYWORD"
    assert fields["path"]["analyzer"] == ["path_hierarchy", "lowercase"]
    assert fields["body"]["analyzer"] == ["whitespace", "lowercase", "stem"]


def test_unknown_custom_analyzer_parts_are_refused():
    bad = {"analysis": {"analyzer": {"folders": {"tokenizer": "ngram"}}}}
    with pytest.raises(KoshaRequestError):
        IndexOps._schema_from_mappings(MAPPINGS, bad)


def test_keyword_sub_field_is_searched_on_its_parent_and_path_terms_match_prefix_tokens():
    schema = IndexOps._schema_from_mappings(MAPPINGS, SETTINGS)
    rules = IndexOps._mapping_rules(schema)
    assert rules == {"aliases": {"title.keyword": "title"}, "paths": {"path"}}
    body = {
        "query": {"bool": {"filter": [
            {"term": {"title.keyword": "Data Breach"}},
            {"term": {"path": "/legal/contracts"}},
        ]}},
        "sort": [{"title.keyword": "asc"}],
        "aggs": {"t": {"terms": {"field": "title.keyword"}}},
    }
    rewritten = IndexOps._rewrite_fields(body, rules)
    assert rewritten["sort"] == [{"title": "asc"}]
    assert rewritten["aggs"]["t"]["terms"]["field"] == "title"
    shape, _ = KoshaClient._translate_search(rewritten)
    text = str(shape["filter"])
    assert "{'term': {'title': 'Data Breach'}}" in text, text
    assert "{'contains_tokens': {'field': 'path', 'text': '/legal/contracts', 'mode': 'all'}}" in text, text


def test_empty_path_terms_match_nothing():
    rules = {"aliases": {}, "paths": {"path"}}
    rewritten = IndexOps._rewrite_fields({"terms": {"path": []}}, rules)
    assert KoshaClient._to_filter(rewritten) == {"bool": {"must_not": [{"match_all": {}}]}}


def test_delete_by_query_matches_path_terms_like_search(monkeypatch):
    schema = IndexOps._schema_from_mappings(MAPPINGS, SETTINGS)
    monkeypatch.setattr(IndexOps, "_namespace_schema", lambda self, ns: schema)
    client = KoshaClient(hosts="http://kosha.invalid")
    sent = []
    monkeypatch.setattr(
        client, "_request", lambda method, path, body=None, **kw: sent.append(body) or {"deleted": 0}
    )
    client.delete_by_query(
        index="docs", body={"query": {"bool": {"must_not": [{"term": {"path": "/legal"}}]}}}
    )
    assert sent[0]["filter"] == {"bool": {"must_not": [
        {"contains_tokens": {"field": "path", "text": "/legal", "mode": "all"}},
    ]}}
    # The analyzer changed since: the next delete reads the schema again.
    schema["fields"]["path"]["analyzer"] = ["standard"]
    client.delete_by_query(index="docs", body={"query": {"term": {"path": "/legal"}}})
    assert sent[1]["filter"] == {"term": {"path": "/legal"}}


def test_delete_by_query_refuses_to_run_without_the_mapping(monkeypatch):
    def unreachable(self, ns):
        raise KoshaRequestError(503, "unavailable")

    monkeypatch.setattr(IndexOps, "_namespace_schema", unreachable)
    client = KoshaClient(hosts="http://kosha.invalid")
    monkeypatch.setattr(client, "_request", lambda *a, **kw: pytest.fail("delete was sent"))
    with pytest.raises(KoshaRequestError):
        client.delete_by_query(index="docs", body={"query": {"term": {"path": "/legal"}}})


def test_delete_by_query_with_a_write_only_key_runs_unless_it_negates(monkeypatch):
    def forbidden(self, ns):
        raise KoshaRequestError(403, "forbidden")

    monkeypatch.setattr(IndexOps, "_namespace_schema", forbidden)
    client = KoshaClient(hosts="http://kosha.invalid")
    sent = []
    monkeypatch.setattr(client, "_request", lambda m, p, body=None: sent.append(body) or {"deleted": 1})
    client.delete_by_query(index="docs", body={"query": {"term": {"path": "/legal"}}})
    assert sent[0]["filter"] == {"term": {"path": "/legal"}}
    with pytest.raises(KoshaRequestError):
        client.delete_by_query(
            index="docs",
            body={"query": {"bool": {"must_not": [{"term": {"path": "/legal"}}]}}},
        )
    assert len(sent) == 1


def test_term_values_are_never_renamed_as_fields():
    rules = {"aliases": {"title.keyword": "title"}, "paths": set()}
    for query in (
        {"term": {"field": "title.keyword"}},
        {"terms": {"field": ["title.keyword"]}},
        {"match": {"field": {"query": "title.keyword"}}},
    ):
        assert IndexOps._rewrite_fields(query, rules) == query
    assert IndexOps._rewrite_fields({"term": {"title.keyword": "x"}}, rules) == {"term": {"title": "x"}}
    assert IndexOps._rewrite_fields({"exists": {"field": "title.keyword"}}, rules) == {
        "exists": {"field": "title"}
    }


def test_aggregation_and_knn_names_are_not_query_clauses():
    rules = {"aliases": {"title.keyword": "title"}, "paths": set()}
    body = {
        "aggs": {"terms": {"terms": {"field": "title.keyword"}}},
        "knn": {"match": {"vector": [1.0], "k": 1, "filter": {"term": {"title.keyword": "x"}}}},
    }
    assert IndexOps._rewrite_fields(body, rules) == {
        "aggs": {"terms": {"terms": {"field": "title"}}},
        "knn": {"match": {"vector": [1.0], "k": 1, "filter": {"term": {"title": "x"}}}},
    }


def test_path_terms_over_several_fields_are_refused():
    rules = {"aliases": {}, "paths": {"path"}}
    with pytest.raises(KoshaRequestError, match="several fields"):
        IndexOps._rewrite_fields({"terms": {"path": ["/a"], "status": ["x"]}}, rules)
    assert IndexOps._rewrite_fields({"term": {"path": "/a", "boost": 2}}, rules) == {
        "term": {"path": {"value": "/a", "_kosha_tokens": True}}
    }


def test_get_mapping_returns_multi_fields_and_analyzers(monkeypatch):
    schema = IndexOps._schema_from_mappings(MAPPINGS, SETTINGS)
    client = KoshaClient("http://x", namespace="ns")
    monkeypatch.setattr(IndexOps, "_namespace_schema", lambda self, ns: schema)
    props = client.indices.get_mapping(index="docs")["docs"]["mappings"]["properties"]
    assert props["title"] == {"type": "text", "fields": {"keyword": {"type": "keyword"}}}
    assert props["path"]["analyzer"] == "path_hierarchy"
    assert "title.keyword" not in props
