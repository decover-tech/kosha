import json
"""OpenSearch search body -> Kosha request.

The rule under test throughout: a clause is either translated faithfully or
the request is refused. It is never silently dropped, because dropping a
filter returns documents the caller excluded (and, on a delete, removes
documents the caller meant to keep).
"""

import pytest

from kosha_client import KoshaClient, KoshaRequestError
from kosha_client.client import IndexOps

PROJECT = "7f808c2f2d914c0cbf70912832d51036"


def scope_filter(project=PROJECT):
    """A caller scope filter: a bool with only `should`."""
    return {
        "bool": {
            "should": [{"term": {"projectId": project}}, {"term": {"workspaceId": project}}]
        }
    }


IN_SCOPE = {"bool": {"must_not": [{"term": {"isArchived": False}}]}}
SCOPE_KOSHA = {
    "bool": {
        "should": [{"term": {"projectId": PROJECT}}, {"term": {"workspaceId": PROJECT}}],
        "minimum_should_match": 1,
    }
}


def translate(body):
    kosha, _ = KoshaClient._translate_search(body)
    return kosha


def refused(body):
    with pytest.raises(KoshaRequestError) as raised:
        KoshaClient._translate_search(body)
    assert raised.value.status_code == 400
    return raised.value.error


# ── Filters ────────────────────────────────────────────────────────────────


def test_scope_filter_nested_in_bool_filter_is_kept():
    # The exact nesting the benchmark sends: bool.filter -> bool.filter ->
    # bool.should. Kosha's parser used to reject the inner `filter` (400).
    kosha = translate(
        {
            "query": {
                "bool": {
                    "filter": [{"bool": {"filter": [scope_filter()]}}],
                    "must": [{"match": {"content": "contract"}}],
                }
            }
        }
    )
    assert kosha["query_text"] == "contract"
    assert kosha["filter"] == {"bool": {"must": [SCOPE_KOSHA]}}


def test_booleans_and_numbers_become_the_strings_kosha_stores():
    kosha = translate({"query": {"bool": {"filter": [IN_SCOPE, {"terms": {"pageNumber": [1, 2]}}]}}})
    assert kosha["filter"] == {
        "bool": {
            "must": [
                {"bool": {"must_not": [{"term": {"isArchived": "false"}}]}},
                {"terms": {"pageNumber": ["1", "2"]}},
            ]
        }
    }


def test_should_is_optional_next_to_a_must_and_required_alone():
    # OpenSearch: with a must/filter present and no minimum_should_match,
    # should clauses are optional, so they cannot change a filter's result.
    optional = KoshaClient._to_filter(
        {"bool": {"must": [{"term": {"a": "1"}}], "should": [{"term": {"b": "2"}}]}}
    )
    assert optional == {"bool": {"must": [{"term": {"a": "1"}}]}}

    explicit = KoshaClient._to_filter(
        {
            "bool": {
                "must": [{"term": {"a": "1"}}],
                "should": [{"term": {"b": "2"}}],
                "minimum_should_match": 1,
            }
        }
    )
    assert explicit["bool"]["should"] == [{"term": {"b": "2"}}]
    assert explicit["bool"]["minimum_should_match"] == 1

    alone = KoshaClient._to_filter({"bool": {"should": [{"term": {"b": "2"}}]}})
    assert alone["bool"]["minimum_should_match"] == 1


def test_exists_and_range_options():
    assert KoshaClient._to_filter({"exists": {"field": "startMs"}}) == {
        "exists": {"field": "startMs"}
    }
    ranged = KoshaClient._to_filter(
        {
            "range": {
                "publishedAt": {
                    "gte": "2024-01-01",
                    "lte": "2024-12-31",
                    "format": "strict_date_optional_time",
                    "time_zone": "UTC",
                }
            }
        }
    )
    assert ranged == {"range": {"publishedAt": {"gte": "2024-01-01", "lte": "2024-12-31"}}}


def test_exists_drops_boost_and_refuses_malformed_bodies():
    assert KoshaClient._to_filter({"exists": {"field": "a", "boost": 2}}) == {
        "exists": {"field": "a"}
    }
    assert KoshaClient._to_filter({"exists": {"field": "a", "_name": "has_a"}}) == {
        "exists": {"field": "a"}
    }
    for spec in [None, "a", ["a"], {}, {"field": ""}, {"field": 7}, {"field": "a", "x": 1}]:
        with pytest.raises(KoshaRequestError, match="exists"):
            KoshaClient._to_filter({"exists": spec})


def test_exists_survives_search_translation_in_query_and_bool_context():
    exists = {"exists": {"field": "sentAt"}}
    missing = {"bool": {"must_not": [exists]}}
    assert translate({"query": exists})["filter"] == exists
    assert translate({"query": missing})["filter"] == missing
    assert translate({"query": {"bool": {"filter": [exists]}}})["filter"] == {
        "bool": {"must": [exists]}
    }


def test_named_exists_ignores_metadata_without_changing_the_filter():
    named = {"exists": {"field": "sentAt", "_name": "q1", "boost": 2.0}}
    assert translate({"query": {"bool": {"must_not": [named]}}})["filter"] == {
        "bool": {"must_not": [{"exists": {"field": "sentAt"}}]}
    }


@pytest.mark.parametrize(
    "spec",
    [
        None,
        {},
        "sentAt",
        ["sentAt"],
        {"field": ""},
        {"field": 1},
        {"field": "sentAt", "extra": True},
    ],
)
def test_malformed_exists_is_refused(spec):
    message = refused({"query": {"bool": {"must_not": [{"exists": spec}]}}})
    assert "exists clause" in message


def test_prefix_short_and_long_forms():
    assert KoshaClient._to_filter({"prefix": {"path": "/matters/2026/"}}) == {
        "prefix": {"path": "/matters/2026/"}
    }
    # Long form, default case: sent in the short form.
    assert KoshaClient._to_filter(
        {"prefix": {"path": {"value": "/a/", "boost": 2.0, "rewrite": "constant_score"}}}
    ) == {"prefix": {"path": "/a/"}}
    assert KoshaClient._to_filter(
        {"prefix": {"sku": {"value": "ab", "case_insensitive": True}}}
    ) == {"prefix": {"sku": {"value": "ab", "case_insensitive": True}}}
    assert KoshaClient._to_filter(
        {"prefix": {"sku": {"value": "ab", "case_insensitive": False}}}
    ) == {"prefix": {"sku": "ab"}}


def test_prefix_composes_in_bool_and_query_context():
    kosha = translate(
        {
            "query": {
                "bool": {
                    "must": [{"match": {"content": "contract"}}],
                    "filter": [
                        {"prefix": {"status": "arch"}},
                        {"range": {"createdAt": {"gte": "2026-01-01"}}},
                    ],
                    "must_not": [{"prefix": {"path": "/tmp/"}}],
                }
            }
        }
    )
    assert kosha["query_text"] == "contract"
    assert kosha["filter"] == {
        "bool": {
            "must": [
                {"prefix": {"status": "arch"}},
                {"range": {"createdAt": {"gte": "2026-01-01"}}},
            ],
            "must_not": [{"prefix": {"path": "/tmp/"}}],
        }
    }


@pytest.mark.parametrize(
    "clause",
    [
        {"has_child": {"type": "comment", "query": {"match_all": {}}}},
        {"prefix": {"title": {"value": "ab", "fuzziness": 1}}},
        {"prefix": {"title": 12}},
        {"prefix": {"title": "ab", "path": "/a"}},
        {"prefix": {"title": {"case_insensitive": True}}},
        {"prefix": {"title": {"value": "ab", "case_insensitive": "yes"}}},
        {"bool": {"should": [{"term": {"a": "1"}}], "minimum_should_match": "75%"}},
    ],
)
def test_filters_kosha_cannot_express_are_refused(clause):
    message = refused({"query": {"bool": {"filter": [clause]}}})
    assert "unsupported by Kosha" in message


# ── Text ───────────────────────────────────────────────────────────────────


def test_match_defaults_to_or_like_opensearch():
    kosha = translate({"query": {"match": {"content": "breach of contract"}}})
    assert kosha["query_text"] == "breach of contract"
    assert kosha["operator"] == "or"
    kosha = translate(
        {"query": {"match": {"content": {"query": "breach contract", "operator": "and"}}}}
    )
    assert kosha["operator"] == "and"


def test_one_term_across_fields_is_one_clause():
    # A typical keyword query builder searches each term in four fields:
    # one clause over those four fields (Kosha's `fields`, #249).
    per_field = [
        {"match": {field: {"query": "indemnity"}}}
        for field in ("content", "title", "author", "labels")
    ]
    kosha = translate(
        {
            "query": {
                "bool": {
                    "must": [{"bool": {"should": per_field, "minimum_should_match": 1}}],
                    "filter": [scope_filter()],
                }
            }
        }
    )
    assert kosha["query_text"] == "indemnity"
    assert kosha["fields"] == ["content", "title", "author", "labels"]
    assert kosha["filter"] == SCOPE_KOSHA


def test_match_on_a_field_restricts_and_boosts_it():
    kosha = translate({"query": {"match": {"title": {"query": "indemnity", "boost": 2}}}})
    assert kosha["query_text"] == "indemnity"
    assert kosha["fields"] == ["title^2"]
    kosha = translate({"query": {"match": {"content": "indemnity"}}})
    assert kosha["fields"] == ["content"]


def test_multi_match_maps_fields_and_boosts():
    kosha = translate(
        {
            "query": {
                "multi_match": {
                    "query": "breach of contract",
                    "fields": ["title^3", "content"],
                    "type": "most_fields",
                    "operator": "and",
                }
            }
        }
    )
    assert kosha["query_text"] == "breach of contract"
    assert kosha["operator"] == "and"
    assert kosha["fields"] == ["title^3", "content"]
    # No fields (or `*`) searches every text field: no restriction.
    for spec in ({"query": "x"}, {"query": "x", "fields": ["*"]}):
        assert "fields" not in translate({"query": {"multi_match": spec}})


def test_same_term_in_several_fields_keeps_the_highest_boost():
    should = [
        {"match": {"title": {"query": "indemnity", "boost": 2}}},
        {"match": {"title": {"query": "indemnity", "boost": 5}}},
        {"match": {"content": {"query": "indemnity"}}},
    ]
    kosha = translate({"query": {"bool": {"should": should, "minimum_should_match": 1}}})
    assert kosha["fields"] == ["title^5", "content"]


def test_required_clauses_on_different_fields_search_their_union():
    kosha = translate(
        {
            "query": {
                "bool": {
                    "must": [
                        {"match": {"title": "indemnity"}},
                        {"match": {"content": "liability"}},
                    ]
                }
            }
        }
    )
    assert kosha["query_text"] == "indemnity liability"
    assert kosha["fields"] == ["title", "content"]
    # One clause over every field lifts the restriction.
    kosha = translate(
        {
            "query": {
                "bool": {
                    "must": [
                        {"match": {"title": "indemnity"}},
                        {"multi_match": {"query": "liability"}},
                    ]
                }
            }
        }
    )
    assert "fields" not in kosha


def test_one_phrase_across_fields_keeps_every_field():
    should = [
        {"match_phrase": {field: "breach of contract"}} for field in ("content", "title")
    ]
    kosha = translate({"query": {"bool": {"should": should, "minimum_should_match": 1}}})
    assert kosha["match_phrase"] == {
        "field": "content",
        "phrase": "breach of contract",
        "slop": 0,
        "fields": ["content", "title"],
    }


def test_several_required_terms_are_joined_with_and():
    kosha = translate(
        {
            "query": {
                "bool": {
                    "must": [
                        {"match": {"content": "indemnity"}},
                        {"match": {"content": "liability"}},
                    ]
                }
            }
        }
    )
    assert kosha["query_text"] == "indemnity liability"
    assert kosha["operator"] == "and"


def test_or_of_terms_is_or():
    kosha = translate(
        {
            "query": {
                "bool": {
                    "should": [
                        {"match": {"content": "indemnity"}},
                        {"match": {"content": "liability"}},
                    ],
                    "minimum_should_match": 1,
                }
            }
        }
    )
    assert kosha["query_text"] == "indemnity liability"
    assert kosha["operator"] == "or"


def test_optional_score_boosts_are_scored_not_required():
    # #715: an optional should clause raises the score of what it matches.
    kosha = translate(
        {
            "query": {
                "bool": {
                    "must": [{"match": {"content": "indemnity"}}],
                    "should": [{"match_phrase": {"content": {"query": "indemnity", "boost": 2}}}],
                    "minimum_should_match": 0,
                }
            }
        }
    )
    assert kosha["query_text"] == ""
    assert kosha["filter"] == {
        "contains_tokens": {"field": "content", "text": "indemnity", "mode": "any"}
    }
    assert kosha["rank_by"]["sum"] == [
        {"bm25": {"field": "content", "query": "indemnity"}, "weight": 1.0},
        {"bm25": {"field": "content", "query": "indemnity"}, "weight": 2.0},
        {"filter": {"match_all": {}}, "weight": 0},
    ]


def test_optional_should_with_a_sort_keeps_the_text_query():
    kosha = translate(
        {
            "sort": [{"filed": "desc"}],
            "query": {
                "bool": {
                    "must": [{"match": {"content": "indemnity"}}],
                    "should": [{"term": {"tag": "x"}}],
                }
            },
        }
    )
    assert kosha["query_text"] == "indemnity"
    assert "rank_by" not in kosha


@pytest.mark.parametrize(
    "query, want",
    [
        (
            {"bool": {"must_not": [{"match": {"content": "draft"}}]}},
            {"bool": {"must_not": [
                {"contains_tokens": {"field": "content", "text": "draft", "mode": "any"}}
            ]}},
        ),
        (
            {"bool": {"should": [{"match": {"content": "a"}}, {"term": {"tag": "x"}}],
                      "minimum_should_match": 1}},
            {"bool": {"should": [
                {"contains_tokens": {"field": "content", "text": "a", "mode": "any"}},
                {"term": {"tag": "x"}},
            ], "minimum_should_match": 1}},
        ),
        (
            {"bool": {"must": [
                {"match_phrase": {"content": "first phrase"}},
                {"match_phrase": {"content": {"query": "second phrase", "slop": 2}}},
            ]}},
            {"bool": {"must": [
                {"contains_token_sequence": {"field": "content", "text": "first phrase"}},
                {"contains_token_sequence": {"field": "content", "text": "second phrase", "slop": 2}},
            ]}},
        ),
        (
            {"bool": {"should": [{"match": {"content": w}} for w in ("a", "b", "c")],
                      "minimum_should_match": 2}},
            {"bool": {"should": [
                {"contains_tokens": {"field": "content", "text": w, "mode": "any"}}
                for w in ("a", "b", "c")
            ], "minimum_should_match": 2}},
        ),
    ],
)
def test_boolean_text_queries_become_a_filter_tree(query, want):
    # #715: shapes the one-text-query plan cannot hold.
    kosha = translate({"query": query})
    assert kosha["query_text"] == ""
    assert kosha["filter"] == want
    if "rank_by" in kosha:  # absent when nothing scores (a bare must_not)
        assert kosha["rank_by"]["sum"][-1] == {"filter": {"match_all": {}}, "weight": 0}


def test_phrase_inside_a_bool_is_kept():
    # This is the benchmark's phrase request. The phrase used to be dropped,
    # leaving a project-wide filter query: every phrase "matched" 10,000.
    kosha = translate(
        {
            "size": 20,
            "track_total_hits": True,
            "request_cache": False,
            "query": {
                "bool": {
                    "filter": [scope_filter()],
                    "must": [{"match_phrase": {"content": "breach of contract"}}],
                }
            },
        }
    )
    assert kosha["match_phrase"] == {
        "field": "content",
        "phrase": "breach of contract",
        "slop": 0,
    }
    assert kosha["query_text"] == ""
    assert kosha["filter"] == SCOPE_KOSHA
    assert kosha["exact_total_hits"] is True
    assert kosha["no_cache"] is True


@pytest.mark.parametrize(
    "query",
    [
        # Proximity.
        {"span_near": {"clauses": [], "slop": 3}},
        {"intervals": {"content": {"fuzzy": {"term": "a"}}}},
        {"script_score": {"query": {"match_all": {}}, "script": {"source": "1"}}},
    ],
)
def test_queries_kosha_cannot_express_are_refused(query):
    assert "unsupported by Kosha" in refused({"query": query})


# ── Vector search ──────────────────────────────────────────────────────────


def test_knn_filter_is_carried_into_the_vector_search():
    vector = [0.1] * 16
    kosha = translate(
        {
            "size": 10,
            "query": {
                "knn": {
                    "contentEmbedding": {
                        "vector": vector,
                        "k": 30,
                        "filter": {"bool": {"must": [scope_filter(), IN_SCOPE]}},
                    }
                }
            },
        }
    )
    knn = kosha["knn"]
    assert knn["field"] == "contentEmbedding"
    assert knn["k"] == 30 and knn["vector"] == vector
    assert knn["filter"] == {
        "bool": {
            "must": [
                SCOPE_KOSHA,
                {"bool": {"must_not": [{"term": {"isArchived": "false"}}]}},
            ]
        }
    }


def test_knn_query_text_is_passed_through_for_server_side_embedding():
    kosha = translate(
        {
            "size": 5,
            "query": {
                "knn": {
                    "contentEmbedding": {
                        "query_text": "termination for convenience",
                        "k": 5,
                        "filter": {"bool": {"must": [scope_filter()]}},
                    }
                }
            },
        }
    )
    knn = kosha["knn"]
    assert knn["field"] == "contentEmbedding"
    assert knn["query_text"] == "termination for convenience"
    assert "vector" not in knn
    assert knn["k"] == 5 and knn["filter"] == {"bool": {"must": [SCOPE_KOSHA]}}

    message = refused(
        {
            "query": {
                "knn": {
                    "contentEmbedding": {"vector": [0.1] * 4, "query_text": "x"}
                }
            }
        }
    )
    assert "query_text" in message


def test_knn_vectors_and_scoring_are_passed_through_for_late_interaction():
    bag = [[0.1] * 16, [0.2] * 16, [0.3] * 16]
    kosha = translate(
        {
            "size": 10,
            "query": {
                "knn": {
                    "tokens": {
                        "vectors": bag,
                        "scoring": "late_interaction",
                        "k": 10,
                        "num_candidates": 50,
                        "filter": {"bool": {"must": [scope_filter()]}},
                    }
                }
            },
        }
    )
    knn = kosha["knn"]
    assert knn["field"] == "tokens"
    assert knn["vectors"] == bag
    assert knn["scoring"] == "late_interaction"
    assert "vector" not in knn and "query_text" not in knn
    assert knn["k"] == 10 and knn["num_candidates"] == 50
    assert knn["filter"] == {"bool": {"must": [SCOPE_KOSHA]}}

    # Without `scoring` the server infers late interaction from `vectors`;
    # tuples are sent as lists.
    kosha = translate({"knn": {"tokens": {"vectors": [tuple(bag[0])]}}})
    assert kosha["knn"]["vectors"] == [bag[0]]
    assert "scoring" not in kosha["knn"]

    # `scoring` with a single `vector` (a one-token bag) is passed as is.
    kosha = translate(
        {"query": {"knn": {"tokens": {"vector": bag[0], "scoring": "late_interaction"}}}}
    )
    assert kosha["knn"]["vector"] == bag[0]
    assert kosha["knn"]["scoring"] == "late_interaction"

    assert "vectors" in refused(
        {"query": {"knn": {"tokens": {"vector": bag[0], "vectors": bag}}}}
    )
    assert "query_text" in refused(
        {"query": {"knn": {"tokens": {"vectors": bag, "query_text": "x"}}}}
    )


def test_knn_filter_that_cannot_be_expressed_refuses_the_search():
    message = refused(
        {
            "query": {
                "knn": {
                    "contentEmbedding": {
                        "vector": [0.1] * 16,
                        "k": 5,
                        "filter": {"has_child": {"type": "comment", "query": {}}},
                    }
                }
            }
        }
    )
    assert "has_child" in message


# ── Everything around the query ────────────────────────────────────────────


def test_paging_sort_collapse_source_and_highlight():
    kosha, context = KoshaClient._translate_search(
        {
            "from": 40,
            "size": 20,
            "query": {"match": {"content": "contract"}},
            "sort": [{"_score": {"order": "desc"}}, {"pageNumber": {"order": "asc"}}, "_doc"],
            "collapse": {"field": "documentId"},
            "_source": {"excludes": ["contentEmbedding"]},
            "highlight": {
                "fields": {
                    "content": {"number_of_fragments": 0, "pre_tags": ["<b>"], "post_tags": ["</b>"]}
                }
            },
        }
    )
    assert (kosha["from"], kosha["max_results"]) == (40, 20)
    assert kosha["sort"] == [
        {"_score": {"order": "desc"}},
        {"pageNumber": {"order": "asc", "missing": "_last"}},
        {"_id": {"order": "asc"}},
    ]
    assert kosha["collapse"] == {"field": "documentId"}
    assert kosha["source_excludes"] == ["contentEmbedding"]
    assert kosha["highlight"] == {"fields": {"content": {"pre_tags": ["<b>"], "post_tags": ["</b>"]}}}
    assert context["collapse_field"] == "documentId"

    assert translate({"_source": ["documentId"]})["source_includes"] == ["documentId"]
    assert translate({"_source": False})["source_includes"] == []
    cursor = translate({"from": 40, "size": 5, "sort": [{"_id": "asc"}], "search_after": [""]})
    assert (cursor["from"], cursor["max_results"], cursor["search_after"]) == (0, 5, [""])


def test_aggregations_pass_through_and_sub_aggregations_are_refused():
    aggs = {
        "per_document": {"terms": {"field": "documentId", "size": 1000}},
        "total_documents": {"cardinality": {"field": "documentId", "precision_threshold": 40000}},
    }
    assert translate({"size": 0, "aggs": aggs})["aggs"] == aggs
    message = refused(
        {
            "aggs": {
                "a": {
                    "terms": {"field": "authorEmail"},
                    "aggs": {"docs": {"terms": {"field": "documentId"}}},
                }
            }
        }
    )
    assert "sub-aggregations" in message
    assert "top_hits options" in refused({"aggs": {"one": {"top_hits": {"explain": True}}}})
    assert "stats" in refused({"aggs": {"s": {"stats": {"field": "pageNumber"}}}})
    assert "sub-aggregations under 'max'" in refused(
        {"aggs": {"m": {"max": {"field": "a"}, "aggs": {"x": {"min": {"field": "b"}}}}}}
    )


def test_metric_aggregations_and_metric_sub_aggregations_pass_through():
    metrics = {
        kind: {kind: {"field": "pageNumber"}}
        for kind in ("min", "max", "sum", "avg", "value_count")
    }
    assert translate({"size": 0, "aggs": metrics})["aggs"] == metrics
    nested = {
        "by_sender": {
            "terms": {"field": "senderEmail"},
            "meta": {"ignored": True},
            "aggregations": {"pages": {"sum": {"field": "pageNumber"}}},
        }
    }
    assert translate({"size": 0, "aggs": nested})["aggs"] == {
        "by_sender": {
            "terms": {"field": "senderEmail"},
            "aggs": {"pages": {"sum": {"field": "pageNumber"}}},
        }
    }


def test_percentiles_pass_through_top_level_and_as_a_sub_aggregation():
    aggs = {
        "latency": {"percentiles": {"field": "tookMs", "percents": [50, 95, 99], "keyed": False}},
        "by_sender": {
            "terms": {"field": "senderEmail"},
            "aggs": {"pages": {"percentiles": {"field": "pageNumber"}}},
        },
    }
    assert translate({"size": 0, "aggs": aggs})["aggs"] == aggs
    assert "sub-aggregations under 'percentiles'" in refused(
        {"aggs": {"p": {"percentiles": {"field": "a"}, "aggs": {"x": {"min": {"field": "b"}}}}}}
    )
    assert "percentile_ranks" in refused({"aggs": {"r": {"percentile_ranks": {"field": "a", "values": [1]}}}})


def test_histogram_aggregations_pass_through_with_metric_sub_aggregations():
    aggs = {
        "by_size": {"histogram": {"field": "bytes", "interval": 1024, "min_doc_count": 1}},
        "over_time": {
            "date_histogram": {"field": "sentAt", "fixed_interval": "1h", "offset": "+30m"},
            "aggs": {"pages": {"sum": {"field": "pageNumber"}}},
        },
    }
    assert translate({"size": 0, "aggs": aggs})["aggs"] == aggs
    assert "sub-aggregations other than" in refused(
        {
            "aggs": {
                "h": {
                    "histogram": {"field": "bytes", "interval": 1},
                    "aggs": {"t": {"terms": {"field": "senderEmail"}}},
                }
            }
        }
    )


def test_histogram_calendar_time_zone_and_bounds_options_are_forwarded():
    # Issues #300-#302: the options reach Kosha untouched (it validates
    # them), and the bucket aggregation passthrough keeps nested metrics.
    aggs = {
        "per_month": {
            "date_histogram": {
                "field": "sentAt",
                "calendar_interval": "1M",
                "time_zone": "America/New_York",
                "offset": "+6h",
                "min_doc_count": 0,
                "extended_bounds": {"min": "2024-01-01", "max": "2024-12-31"},
                "hard_bounds": {"min": "2023-07-01", "max": 1735689600000},
            },
            "aggs": {"pages": {"sum": {"field": "pageNumber"}}},
        },
        "per_quarter": {
            "date_histogram": {"field": "sentAt", "calendar_interval": "quarter", "time_zone": "+05:30"}
        },
        "by_size": {
            "histogram": {
                "field": "bytes",
                "interval": 1024,
                "extended_bounds": {"min": 0, "max": 8192},
                "hard_bounds": {"min": 0, "max": 65536},
            }
        },
    }
    assert translate({"size": 0, "aggs": aggs})["aggs"] == aggs
    assert translate({"size": 0, "aggregations": aggs})["aggs"] == aggs


def test_response_reports_relation_sort_values_collapse_fields_and_highlight():
    client = KoshaClient(hosts=["http://localhost:9"], api_key="k")
    result = {
        "total_hits": 10000,
        "total_hits_relation": "gte",
        "aggregations": {"per_document": {"buckets": []}},
        "results": [
            {
                "doc_id": "c1",
                "score": 3.5,
                "highlight": {"content": ["a <b>contract</b>"]},
                "fields": [
                    {"name": "documentId", "field_type": "Text", "value": "docA"},
                    {"name": "pageNumber", "field_type": "Float", "value": "7"},
                ],
            }
        ],
    }
    context = {
        "sort": [{"_score": {"order": "desc"}}, {"pageNumber": {"order": "asc"}}, {"_id": {"order": "asc"}}],
        "collapse_field": "documentId.keyword",
    }
    response = client._build_search_response(result, took_ms=3, context=context)
    assert response["hits"]["total"] == {"value": 10000, "relation": "gte"}
    hit = response["hits"]["hits"][0]
    assert hit["sort"] == [3.5, 7.0, "c1"]
    assert hit["fields"] == {"documentId.keyword": ["docA"]}
    assert hit["highlight"] == {"content": ["a <b>contract</b>"]}
    assert response["aggregations"] == {"per_document": {"buckets": []}}


def test_highlight_translates_every_field_with_its_own_tags():
    """#195: several fields, per-field tags, top-level tags as the fallback."""
    kosha = translate(
        {
            "query": {"match": {"content": "contract"}},
            "highlight": {
                "pre_tags": ["<em>"],
                "post_tags": ["</em>"],
                "fields": {
                    "title": {},
                    "content": {"pre_tags": "<mark>", "post_tags": ["</mark>"], "fragment_size": 50},
                },
            },
        }
    )
    assert kosha["highlight"] == {
        "pre_tags": ["<em>"],
        "post_tags": ["</em>"],
        "fields": {"title": {}, "content": {"pre_tags": ["<mark>"], "post_tags": ["</mark>"]}},
    }
    # ES's ordered list form, order kept.
    listed = translate({"highlight": {"fields": [{"b": {}}, {"a": None}]}})["highlight"]
    assert list(listed["fields"]) == ["b", "a"]
    assert "fields" in refused({"highlight": {"fields": "content"}})


def test_highlight_round_trip_through_search(monkeypatch):
    """#195: ES request -> Kosha request -> Kosha response -> ES hit."""
    client = KoshaClient(hosts=["http://localhost:9"], api_key="k", namespace="idx")
    sent = {}

    def fake_request(method, path, body=None):
        sent.update(body=body)
        # What the server answers for a `highlight.fields` request: the
        # per-field map, with fields the hit lacks left out.
        return {
            "total_hits": 1,
            "results": [
                {
                    "doc_id": "c1",
                    "score": 1.0,
                    "fields": [
                        {"name": "title", "field_type": "Text", "value": "Contract law"},
                        {"name": "content", "field_type": "Text", "value": "a contract"},
                    ],
                    "highlight": {
                        "title": ["<mark>Contract</mark> law"],
                        "content": ["a <em>contract</em>"],
                    },
                }
            ],
        }

    monkeypatch.setattr(client, "_request", fake_request)
    response = client.search(
        body={
            "query": {"match": {"content": "contract"}},
            "highlight": {
                "pre_tags": ["<em>"],
                "post_tags": ["</em>"],
                "fields": {
                    "title": {"pre_tags": ["<mark>"], "post_tags": ["</mark>"]},
                    "content": {},
                    "missing": {},
                },
            },
        }
    )
    assert sent["body"]["highlight"]["fields"] == {
        "title": {"pre_tags": ["<mark>"], "post_tags": ["</mark>"]},
        "content": {},
        "missing": {},
    }
    hit = response["hits"]["hits"][0]
    assert hit["highlight"] == {
        "title": ["<mark>Contract</mark> law"],
        "content": ["a <em>contract</em>"],
    }
    # No highlight requested (or nothing matched): no `highlight` key.
    monkeypatch.setattr(
        client,
        "_request",
        lambda *a, **k: {"total_hits": 1, "results": [{"doc_id": "c2", "score": 1.0, "fields": []}]},
    )
    assert "highlight" not in client.search(body={"query": {"match_all": {}}})["hits"]["hits"][0]


def test_count_counts_the_query_it_was_given(monkeypatch):
    client = KoshaClient(hosts=["http://localhost:9"], api_key="k", namespace="idx")
    sent = {}

    def fake_request(method, path, body=None):
        sent.update(method=method, path=path, body=body)
        return {"results": [], "total_hits": 42, "total_hits_relation": "eq"}

    monkeypatch.setattr(client, "_request", fake_request)
    out = client.count(index="idx", body={"query": {"bool": {"filter": [scope_filter()]}}})
    assert out["count"] == 42
    assert sent["body"]["filter"] == {"bool": {"must": [SCOPE_KOSHA]}}
    assert sent["body"]["max_results"] == 0
    assert sent["body"]["exact_total_hits"] is True


def test_fuzzy_and_match_with_fuzziness_use_the_native_fuzzy_query():
    # #720
    kosha = translate({"query": {"fuzzy": {"title": {"value": "shoe", "fuzziness": "2"}}}})
    assert kosha["fuzzy"] == {"field": "title", "value": "shoe", "fuzziness": 2}
    assert kosha["operator"] == "and"
    kosha = translate(
        {"query": {"match": {"title": {"query": "red shoe", "fuzziness": "AUTO", "prefix_length": 1}}}}
    )
    assert kosha["fuzzy"] == {"field": "title", "value": "red shoe", "fuzziness": "AUTO", "prefix_length": 1}
    assert kosha["operator"] == "or"
    assert kosha["query_text"] == ""


@pytest.mark.parametrize("body", [{}, {"query": {"match_all": {}}}, {"query": {"bool": {}}}])
def test_match_all_or_no_query_matches_every_document(body):
    # #720: a Kosha search with neither text nor a filter matches nothing.
    assert translate(body)["filter"] == {"match_all": {}}


@pytest.mark.parametrize(
    "clause, values",
    [
        ({"ids": {"values": ["a", "b"]}}, ["a", "b"]),
        ({"term": {"_id": "abc"}}, ["abc"]),
        ({"term": {"_id": {"value": "abc"}}}, ["abc"]),
        ({"terms": {"_id": ["a", "b"]}}, ["a", "b"]),
    ],
)
def test_ids_and_term_on_id_become_an_ids_filter(clause, values):
    # #720
    kosha = translate({"query": {"bool": {"filter": [clause, {"term": {"status": "open"}}]}}})
    assert kosha["filter"]["bool"]["must"][0] == {"ids": {"values": values}}


@pytest.mark.parametrize(
    "bounds, want",
    [
        ({"gte": "2024-01-31||+1M/M"}, {"gte": "2024-02-01"}),
        ({"lte": "2024-01-31||/d"}, {"lte": "2024-01-31T23:59:59.999Z"}),
        ({"gt": "2024-03-10||-1w/d", "time_zone": "+01:00"}, {"gt": "2024-03-03T22:59:59.999Z"}),
        ({"gte": "2024-01-01", "time_zone": "-05:00"}, {"gte": "2024-01-01T05:00:00.000Z"}),
        ({"gte": "2024-01-01"}, {"gte": "2024-01-01"}),
    ],
)
def test_range_date_math_and_time_zone_resolve_to_utc(bounds, want):
    # #720
    assert KoshaClient._to_filter({"range": {"filed": bounds}}) == {"range": {"filed": want}}


def test_min_score_drops_lower_scoring_hits_from_the_page():
    # #720
    client = KoshaClient.__new__(KoshaClient)
    client._namespace = "ns"
    result = {"results": [{"doc_id": "a", "score": 2.0}, {"doc_id": "b", "score": 0.5}]}
    response = client._build_search_response(result, context={"min_score": 1.0})
    assert [h["_id"] for h in response["hits"]["hits"]] == ["a"]


def test_highlight_fragment_options_shape_the_marked_up_values():
    # #720
    body = {"highlight": {"fields": {"t": {"fragment_size": 10, "number_of_fragments": 1}, "u": {"no_match_size": 4}, "v": {}}}}
    kosha, context = KoshaClient._translate_search(body)
    assert kosha["highlight"]["fields"] == {"t": {}, "u": {}, "v": {}}
    shaped = KoshaClient._shape_highlight(
        {
            "t": ["one two three <b>four</b> five six seven eight", "<b>x</b>"],
            "u": ["plain text"],
            "v": ["kept whole"],
        },
        context["highlight_options"],
    )
    assert shaped == {"t": ["three <b>four</b> five"], "u": ["plai"], "v": ["kept whole"]}
    whole = KoshaClient._shape_fragments(["a <b>b</b> c", "none"], {"pre": "<b>", "post": "</b>", "number_of_fragments": 0})
    assert whole == ["a <b>b</b> c"]


def test_function_score_becomes_rank_by_modifiers():
    # #720
    kosha, _ = KoshaClient._translate_search({"query": {"function_score": {
        "query": {"match": {"title": "x"}},
        "field_value_factor": {"field": "votes", "modifier": "log1p"},
        "functions": [{"exp": {"published": {"origin": "now", "scale": "10d"}}, "weight": 3}],
        "score_mode": "sum", "boost_mode": "sum",
    }}})
    assert kosha["rank_by"] == {
        "functions": [
            {"decay": {"field": "published", "function": "exp", "origin": "now", "scale": "10d"}, "weight": 3.0},
            {"field_value": {"field": "votes", "modifier": "log1p"}},
        ],
        "score_mode": "sum",
        "boost_mode": "sum",
    }
    for bad in ({"random_score": {}}, {"script_score": {"script": "1"}}):
        with pytest.raises(KoshaRequestError):
            KoshaClient._translate_search({"query": {"function_score": {"functions": [bad]}}})


def test_cosine_script_score_becomes_filtered_knn():
    # #720
    kosha, _ = KoshaClient._translate_search({"size": 25, "query": {"script_score": {
        "query": {"term": {"status": "open"}},
        "script": {"source": "cosineSimilarity(params.v, 'emb') + 1.0", "params": {"v": [1.0, 0.0]}},
    }}})
    assert kosha["knn"]["field"] == "emb"
    assert kosha["knn"]["vector"] == [1.0, 0.0]
    assert kosha["knn"]["k"] == 25
    assert kosha["knn"]["filter"] == {"term": {"status": "open"}}
    with pytest.raises(KoshaRequestError):
        KoshaClient._translate_search({"query": {"script_score": {"query": {"match_all": {}}, "script": {"source": "_score * 2"}}}})


def test_cardinality_nests_under_terms():
    # #718
    aggs = {"t": {"terms": {"field": "tag"}, "aggs": {"docs": {"cardinality": {"field": "docId"}}}}}
    assert KoshaClient._translate_search({"size": 0, "aggs": aggs})[0]["aggs"] == aggs


def test_lower_day_bounds_stay_bare_dates():
    # A stored `2024-02-01` must not sort before an exclusive `lt` at that midnight.
    assert KoshaClient._date_bound("2024-02-01||/d", "lt", None) == "2024-02-01"
    assert KoshaClient._date_bound("2024-02-01||+1d", "gte", None) == "2024-02-02"
    assert KoshaClient._date_bound("2024-02-01||/d", "lte", None) == "2024-02-01T23:59:59.999Z"


def test_blank_required_match_matches_nothing():
    kosha = translate({"query": {"match": {"title": "  "}}})
    assert kosha["filter"] == {"bool": {"must_not": [{"match_all": {}}]}}


def test_bulk_items_keep_request_order(monkeypatch):
    client = KoshaClient("http://x", namespace="ns")
    monkeypatch.setattr(client, "_request", lambda *a, **k: {})
    out = client.bulk(
        body=[
            {"update": {"_id": "1"}},
            {"script": {"source": "ctx._source.n += 1"}},
            {"index": {"_id": "2"}},
            {"n": 1},
        ]
    )
    assert [next(iter(item)) for item in out["items"]] == ["update", "index"]
    assert out["items"][0]["update"]["status"] == 200
    assert out["items"][1]["index"]["_id"] == "2"
    assert out["errors"] is False


class _TopHitsServer:
    """Answers the aggregation search with two buckets, and each top_hits
    search with the documents of the bucket its filter names."""

    def __init__(self):
        self.calls = []

    def __call__(self, method, path, body=None, **_):
        self.calls.append(body)
        if "aggs" in body:
            buckets = [{"key": "a", "doc_count": 2}, {"key": "b", "doc_count": 1}]
            return {"results": [], "total_hits": 3, "aggregations": {"t": {"buckets": buckets}}}
        key = body["filter"]["bool"]["must"][1]["term"]["tag"] if "bool" in body["filter"] else "*"
        hit = {"doc_id": f"{key}1", "score": 1.0, "fields": [{"name": "tag", "value": key}]}
        return {"results": [hit], "total_hits": 1}


def test_top_hits_runs_one_search_per_terms_bucket(monkeypatch):
    # #718
    client = KoshaClient("http://x", namespace="ns")
    server = _TopHitsServer()
    monkeypatch.setattr(client, "_request", server)
    out = client.search(
        body={
            "size": 0,
            "query": {"term": {"kind": "mail"}},
            "aggs": {
                "t": {
                    "terms": {"field": "tag"},
                    "aggs": {"top": {"top_hits": {"size": 1, "sort": [{"sentAt": "desc"}], "_source": ["tag"]}}},
                },
                "latest": {"top_hits": {"size": 2}},
            },
        }
    )
    first, *rest = server.calls
    assert first["aggs"] == {"t": {"terms": {"field": "tag"}}}
    assert len(rest) == 3
    per_bucket = [c for c in rest if "bool" in c["filter"]]
    assert per_bucket[0]["filter"]["bool"]["must"] == [{"term": {"kind": "mail"}}, {"term": {"tag": "a"}}]
    assert per_bucket[0]["max_results"] == 1
    assert per_bucket[0]["sort"] == [{"sentAt": {"order": "desc", "missing": "_last"}}]
    assert per_bucket[0]["source_includes"] == ["tag"]
    buckets = out["aggregations"]["t"]["buckets"]
    assert buckets[0]["top"]["hits"]["hits"][0]["_id"] == "a1"
    assert buckets[1]["top"]["hits"]["hits"][0]["_id"] == "b1"
    assert out["aggregations"]["latest"]["hits"]["total"]["value"] == 1


def test_top_hits_is_bounded_and_refuses_unknown_options():
    with pytest.raises(KoshaRequestError, match="fetch budget"):
        KoshaClient._translate_search(
            {"aggs": {"t": {"terms": {"field": "f", "size": 5000}, "aggs": {"h": {"top_hits": {"size": 3}}}}}}
        )
    with pytest.raises(KoshaRequestError, match="top_hits options"):
        KoshaClient._translate_search({"aggs": {"h": {"top_hits": {"script_fields": {}}}}})
    with pytest.raises(KoshaRequestError, match="top_hits under"):
        KoshaClient._translate_search(
            {"aggs": {"d": {"histogram": {"field": "n", "interval": 1}, "aggs": {"h": {"top_hits": {}}}}}}
        )


def test_zero_minimum_should_match_without_required_clauses_still_needs_one():
    body = {"query": {"bool": {
        "should": [{"match": {"title": "breach"}}],
        "must_not": [{"term": {"s": "x"}}],
        "minimum_should_match": 0,
    }}}
    shape, _ = KoshaClient._translate_search(body)
    assert shape.get("filter") or shape.get("text") or shape.get("query"), shape
    assert KoshaClient._should_need({"minimum_should_match": 0}, has_required=False) == 1
    assert KoshaClient._should_need({"minimum_should_match": 0}, has_required=True) == 0


def test_top_hits_refuses_knn_searches():
    client = KoshaClient("http://x", namespace="ns")
    with pytest.raises(KoshaRequestError):
        client._run_top_hits({"knn": {"field": "emb", "vector": [1.0], "k": 3}}, [], {})


def test_top_hits_keep_the_post_filter():
    client = KoshaClient("http://x", namespace="ns")
    sent = []
    client._request = lambda method, path, body=None, **kw: sent.append(body) or {"results": [], "total_hits": 0}
    search = {"query": {"match_all": {}}, "post_filter": {"term": {"s": "x"}}}
    client._top_hits({"namespace": "ns"}, {"size": 1}, None, None, search)
    assert "s" in json.dumps(sent[0]["filter"]), sent[0]


def test_explicit_score_sort_keeps_optional_boosts():
    query = {"bool": {"must": [{"match": {"t": "a"}}],
                      "should": [{"match": {"t": {"query": "b", "boost": 3}}}]}}
    implicit, _ = KoshaClient._translate_search({"query": query})
    explicit, _ = KoshaClient._translate_search({"query": query, "sort": [{"_score": "desc"}]})
    assert "rank_by" in implicit
    assert explicit.get("rank_by") == implicit["rank_by"]


def test_top_hits_keep_the_cache_bypass():
    client = KoshaClient("http://x", namespace="ns")
    sent = []
    client._request = lambda method, path, body=None, **kw: sent.append(body) or {"results": [], "total_hits": 0}
    client._top_hits({"namespace": "ns", "no_cache": True}, {"size": 1}, None, None, {})
    assert sent[0]["no_cache"] is True


def test_geo_filters_and_distance_sort_translation():
    body = {
        "query": {
            "bool": {
                "must": [{"match": {"title": "coffee"}}],
                "filter": [
                    {"geo_bounding_box": {"loc": {"top": 41.0, "left": -74.5, "bottom": 40.5, "right": -73.5}}},
                    {"geo_polygon": {"loc": {"type": "Polygon", "coordinates": [[[-74.5, 40.5], [-73.5, 40.5], [-73.5, 41.0], [-74.5, 41.0], [-74.5, 40.5]]]}}},
                    {"geo_distance": {"distance": "5km", "loc": {"lat": 40.71, "lon": -74.0}}},
                ],
            }
        },
        "sort": [
            {"_geo_distance": {"loc": {"lat": 40.71, "lon": -74.0}, "order": "asc", "unit": "km"}},
            {"_id": "asc"},
        ],
    }
    kosha, ctx = KoshaClient._translate_search(body)
    assert kosha["query_text"] == "coffee"
    assert kosha["filter"]["bool"]["must"][0] == {
        "geo_bounding_box": {
            "loc": {"top_left": {"lat": 41.0, "lon": -74.5}, "bottom_right": {"lat": 40.5, "lon": -73.5}}
        }
    }
    assert len(kosha["filter"]["bool"]["must"][1]["geo_polygon"]["loc"]["points"]) == 4
    assert kosha["filter"]["bool"]["must"][2] == {
        "geo_distance": {"distance": "5km", "loc": {"lat": 40.71, "lon": -74.0}}
    }
    assert kosha["sort"] == [
        {"_geo_distance": {"loc": {"lat": 40.71, "lon": -74.0}, "order": "asc", "unit": "km"}},
        {"_id": {"order": "asc"}},
    ]

    client = KoshaClient("http://x", namespace="places")
    resp = client._build_search_response(
        {"results": [{"doc_id": "d1", "score": 1.0, "fields": [], "sort": [1.25, "d1"]}], "total_hits": 1},
        context=ctx,
    )
    assert resp["hits"]["hits"][0]["sort"] == [1.25, "d1"]

    for bad in [
        {"query": {"geo_shape": {"loc": {"shape": {"type": "envelope"}}}}},
        {"query": {"geo_bounding_box": {"loc": {"top": 10, "left": 0, "bottom": 20, "right": 10}}}},
        {"query": {"geo_polygon": {"loc": {"type": "Polygon", "coordinates": [
            [[0, 0], [10, 0], [10, 10], [0, 10], [0, 0]],
            [[2, 2], [4, 2], [4, 4], [2, 4], [2, 2]],
        ]}}}},
        {"query": {"match_all": {}}, "sort": [{"_geo_distance": {"loc": {"lat": 0, "lon": 0}, "unit": "parsecs"}}]},
        {"query": {"match_all": {}}, "sort": [{"_geo_distance": {"loc": {"lat": 0, "lon": 0}, "mode": "avg"}}]},
    ]:
        with pytest.raises(KoshaRequestError):
            KoshaClient._translate_search(bad)


# ── Type-ahead (#945) ──────────────────────────────────────────────────────


def test_match_bool_prefix_short_long_fuzzy_and_multi_match():
    short = translate({"query": {"match_bool_prefix": {"title": "spicy ram"}}})
    assert short["match_bool_prefix"] == {
        "query": "spicy ram",
        "field": "title",
        "operator": "or",
    }

    detailed = translate(
        {
            "query": {
                "match_bool_prefix": {
                    "title": {
                        "query": "spicy ram",
                        "operator": "and",
                        "fuzziness": "AUTO",
                        "prefix_length": 1,
                        "max_expansions": 25,
                    }
                }
            }
        }
    )
    assert detailed["match_bool_prefix"] == {
        "query": "spicy ram",
        "field": "title",
        "operator": "and",
        "fuzziness": "AUTO",
        "prefix_length": 1,
        "max_expansions": 25,
    }

    mm = translate(
        {
            "query": {
                "multi_match": {
                    "query": "spicy ram",
                    "type": "bool_prefix",
                    "fields": ["title^3", "description"],
                    "fuzziness": 1,
                    "max_expansions": 40,
                }
            }
        }
    )
    assert mm["match_bool_prefix"] == {
        "query": "spicy ram",
        "fields": ["title^3", "description"],
        "operator": "or",
        "fuzziness": 1,
        "max_expansions": 40,
    }


def test_match_phrase_prefix_and_multi_match_phrase_prefix():
    short = translate({"query": {"match_phrase_prefix": {"title": "spicy tonk"}}})
    assert short["match_phrase"] == {
        "phrase": "spicy tonk",
        "field": "title",
        "slop": 0,
        "last_as_prefix": True,
    }

    detailed = translate(
        {
            "query": {
                "match_phrase_prefix": {
                    "title": {"query": "spicy tonk", "slop": 2, "max_expansions": 20}
                }
            }
        }
    )
    assert detailed["match_phrase"] == {
        "phrase": "spicy tonk",
        "field": "title",
        "slop": 2,
        "last_as_prefix": True,
        "max_expansions": 20,
    }

    mm = translate(
        {
            "query": {
                "multi_match": {
                    "query": "spicy tonk",
                    "type": "phrase_prefix",
                    "fields": ["title^2", "body"],
                    "slop": 1,
                    "max_expansions": 30,
                }
            }
        }
    )
    assert mm["match_phrase"] == {
        "phrase": "spicy tonk",
        "field": "title",
        "fields": ["title", "body"],
        "slop": 1,
        "last_as_prefix": True,
        "max_expansions": 30,
    }


def test_type_ahead_validation_errors():
    refused({"query": {"match_bool_prefix": {"title": {"query": "a", "max_expansions": 0}}}})
    refused({"query": {"match_phrase_prefix": {"title": {"query": "a", "max_expansions": -1}}}})
    refused({"query": {"match_bool_prefix": {"title": {"query": "a", "analyzer": "english"}}}})


def test_knn_distance_forwarded_as_underscore_distance():
    client = KoshaClient("http://x", namespace="vecs")
    resp = client._build_search_response(
        {
            "results": [
                {"doc_id": "d1", "score": 0.5, "distance": 1.0, "fields": []},
                {"doc_id": "d2", "score": 0.25, "fields": []},
            ],
            "total_hits": 2,
        },
        context={},
    )
    hits = resp["hits"]["hits"]
    assert hits[0]["_distance"] == 1.0
    assert "_distance" not in hits[1]
