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


def test_edge_ngram_filter_and_tokenizer_translate_in_mappings():
    settings = {
        "analysis": {
            "filter": {
                "ac_filter": {"type": "edge_ngram", "min_gram": 2, "max_gram": 15},
            },
            "tokenizer": {
                "ac_tok": {
                    "type": "edge_ngram",
                    "min_gram": 1,
                    "max_gram": 12,
                    "token_chars": ["letter", "digit"],
                },
            },
            "analyzer": {
                "autocomplete": {
                    "type": "custom",
                    "tokenizer": "standard",
                    "filter": ["lowercase", "asciifolding", "ac_filter"],
                },
                "tok_ac": {
                    "type": "custom",
                    "tokenizer": "ac_tok",
                    "filter": ["lowercase"],
                },
            },
        }
    }
    mappings = {
        "properties": {
            "name": {"type": "text", "analyzer": "autocomplete", "search_analyzer": "standard"},
            "tag": {"type": "text", "analyzer": "tok_ac"},
        }
    }
    fields = IndexOps._schema_from_mappings(mappings, settings)["fields"]
    assert fields["name"]["analyzer"] == ["standard", "lowercase", "asciifolding", "edge_ngram:2:15"]
    assert fields["tag"]["analyzer"] == ["standard@2", "lowercase", "edge_ngram:1:12"]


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


def test_synonym_graph_and_search_analyzer_translate_to_schema_and_inline_sets():
    settings = {
        "analysis": {
            "filter": {
                "food_syn": {
                    "type": "synonym_graph",
                    "synonyms": ["kottu roti, koththu", "spicy, fiery"],
                },
                "shared_syn": {
                    "type": "synonym",
                    "synonyms_set": "global_terms",
                },
            },
            "analyzer": {
                "food_search": {
                    "type": "custom",
                    "tokenizer": "standard",
                    "filter": ["lowercase", "food_syn"],
                },
                "default_search": {
                    "type": "custom",
                    "tokenizer": "standard",
                    "filter": ["lowercase", "shared_syn"],
                },
            },
        }
    }
    mappings = {
        "properties": {
            "name": {
                "type": "text",
                "analyzer": "standard",
                "search_analyzer": "food_search",
            }
        }
    }
    inline: dict[str, list[str]] = {}
    schema = IndexOps._schema_from_mappings(
        mappings, settings, index_name="menu", inline_synonyms=inline
    )
    assert schema is not None
    assert schema["fields"]["name"]["analyzer"] == ["standard"]
    assert schema["fields"]["name"]["search_analyzer"] == [
        "standard",
        "lowercase",
        "synonym:_es_menu_food_syn",
    ]
    assert schema["default_search_analyzer"] == [
        "standard",
        "lowercase",
        "synonym:global_terms",
    ]
    assert inline == {"_es_menu_food_syn": ["kottu roti, koththu", "spicy, fiery"]}


def test_multilingual_sinhala_and_tamil_mappings():
    settings = {
        "analysis": {
            "filter": {
                "si_stop": {"type": "stop", "stopwords": "_sinhala_"},
                "si_stem": {"type": "stemmer", "language": "sinhala"},
                "ta_stop": {"type": "stop", "stopwords": "_tamil_"},
            },
            "analyzer": {
                "si_custom": {
                    "type": "custom",
                    "tokenizer": "standard",
                    "filter": ["lowercase", "si_stop", "si_stem"],
                },
                "ta_custom": {"type": "tamil", "stopwords": ["ஒரு"]},
            },
        }
    }
    mappings = {
        "properties": {
            "title_si": {"type": "text", "analyzer": "sinhala"},
            "title_ta": {"type": "text", "analyzer": "ta_custom"},
            "body_si": {"type": "text", "analyzer": "si_custom"},
        }
    }
    schema = IndexOps._schema_from_mappings(mappings, settings)
    assert schema is not None
    assert schema["fields"]["title_si"]["analyzer"] == ["sinhala"]
    assert schema["fields"]["title_ta"]["analyzer"] == ["tamil"]
    assert schema["fields"]["title_ta"]["stopwords"] == ["ஒரு"]
    assert schema["fields"]["body_si"]["analyzer"] == [
        "standard",
        "lowercase",
        "stop_sinhala",
        "stem_sinhala",
    ]
