"""AgentTools (#584): request bodies and budgeted, agent-shaped results."""

import pytest

from kosha_client import AgentTools, KoshaClient, KoshaConfigError


class FakeTransport:
    def __init__(self, response=None):
        self.calls = []
        self.response = response or {}

    def request(self, method, path, body=None, headers=None):  # noqa: ANN001
        self.calls.append((method, path, body))
        return self.response


def tools(response=None, **kw):
    c = KoshaClient("http://kosha.test", api_key="k")
    c._transport = FakeTransport(response)
    return AgentTools(c, namespace="docs", **kw), c._transport


HIT = {
    "doc_id": "d1",
    "score": 1.5,
    "fields": [
        {"name": "path", "field_type": "Keyword", "value": "/contracts/2024/a.txt"},
        {"name": "body", "field_type": "Text", "value": "x" * 50},
        {"name": "year", "field_type": "Integer", "value": "2024"},
        {"name": "final", "field_type": "Boolean", "value": "true"},
        {"name": "emb", "field_type": "Vector", "value": "[0.1, 0.2]"},
    ],
}


def test_search_body_and_hit_shape():
    t, tr = tools({"results": [HIT], "total_hits": 7, "total_hits_relation": "eq"}, snippet_chars=10)
    out = t.search("indemnity", filter={"term": {"type": "nda"}}, fields=["body"], max_results=5)
    method, path, body = tr.calls[-1]
    assert (method, path) == ("POST", "v1/namespaces/docs/search")
    assert body == {
        "query_text": "indemnity",
        "max_results": 5,
        "filter": {"term": {"type": "nda"}},
        "fields": ["body"],
    }
    assert out == {
        "total_hits": 7,
        "total_hits_relation": "eq",
        "hits": [
            {
                "id": "d1",
                "score": 1.5,
                "path": "/contracts/2024/a.txt",
                "fields": {"body": "x" * 10, "year": 2024, "final": True},
                "truncated_fields": ["body"],
            }
        ],
    }


def test_max_results_is_capped_and_include_fields_keeps_the_path():
    t, tr = tools(max_results_cap=20)
    t.search("q", max_results=1000, include_fields=["title"])
    body = tr.calls[-1][2]
    assert body["max_results"] == 20
    assert body["source_includes"] == ["path", "title"]
    t.filter({"exists": {"field": "x"}}, max_results=0)
    assert tr.calls[-1][2]["max_results"] == 1


def test_semantic_and_hybrid_search():
    t, tr = tools()
    t.semantic_search("emb", vector=[1, 2], k=3, namespace="other")
    method, path, body = tr.calls[-1]
    assert path == "v1/namespaces/other/search"
    assert body == {
        "query_text": "",
        "max_results": 3,
        "knn": {"field": "emb", "k": 3, "vector": [1.0, 2.0]},
        "mode": "semantic",
    }
    t.semantic_search("emb", query="late fees", hybrid=True)
    body = tr.calls[-1][2]
    assert body["query_text"] == "late fees"
    assert body["knn"] == {"field": "emb", "k": 10, "query_text": "late fees"}
    assert body["mode"] == "hybrid"
    with pytest.raises(KoshaConfigError):
        t.semantic_search("emb")
    with pytest.raises(KoshaConfigError):
        t.semantic_search("emb", query="a", vector=[1.0])
    with pytest.raises(KoshaConfigError):
        t.semantic_search("emb", vector=[1.0], hybrid=True)


def test_filter_sort_and_search_after():
    t, tr = tools()
    t.filter(
        {"prefix": {"path": "/contracts/"}},
        sort=[{"date": {"order": "desc"}}, {"_id": {"order": "asc"}}],
        search_after=["2024-01-01", "d9"],
    )
    body = tr.calls[-1][2]
    assert body["query_text"] == ""
    assert body["filter"] == {"prefix": {"path": "/contracts/"}}
    assert body["sort"][0] == {"date": {"order": "desc"}}
    assert body["search_after"] == ["2024-01-01", "d9"]
    with pytest.raises(KoshaConfigError):
        t.filter({})


def test_count_and_aggregate():
    t, tr = tools({"results": [], "total_hits": 42, "total_hits_relation": "eq", "aggregations": {"a": 1}})
    assert t.count({"term": {"type": "nda"}}) == {"count": 42, "relation": "eq"}
    assert tr.calls[-1][2] == {
        "query_text": "",
        "max_results": 0,
        "filter": {"term": {"type": "nda"}},
        "exact_total_hits": True,
    }
    out = t.aggregate({"a": {"terms": {"field": "type"}}}, query="nda")
    assert tr.calls[-1][2] == {"query_text": "nda", "max_results": 0, "aggs": {"a": {"terms": {"field": "type"}}}}
    assert out == {"aggregations": {"a": 1}, "total_hits": 42, "total_hits_relation": "eq"}


def test_branches():
    t, tr = tools()
    t.branch("experiment")
    assert tr.calls[-1] == ("POST", "v1/namespaces/docs/branch", {"name": "experiment"})
    t.list_branches("a/b")
    assert tr.calls[-1] == ("GET", "v1/namespaces/a%2Fb/branches", None)


def test_index_documents_types_fields_and_flushes():
    t, tr = tools({"indexed_count": 1})
    out = t.index_documents(
        [{"id": 1, "fields": {"path": "/a.txt", "body": "hi", "tag": "x", "n": 3, "f": 0.5, "ok": False, "v": [1, 2]}}],
        keyword_fields=["tag"],
    )
    assert out == {"indexed": 1, "flushed": True}
    (_, path, body), (_, flush_path, _) = tr.calls
    assert path == "v1/namespaces/docs/documents"
    assert flush_path == "v1/namespaces/docs/flush"
    assert body["documents"][0]["id"] == "1"
    assert {f["name"]: (f["field_type"], f["value"]) for f in body["documents"][0]["fields"]} == {
        "path": ("Keyword", "/a.txt"),
        "body": ("Text", "hi"),
        "tag": ("Keyword", "x"),
        "n": ("Integer", "3"),
        "f": ("Float", "0.5"),
        "ok": ("Boolean", "false"),
        "v": ("Vector", "[1.0, 2.0]"),
    }
    with pytest.raises(KoshaConfigError):
        t.index_documents([{"id": "x", "fields": {"bad": {"nested": 1}}}])
    with pytest.raises(KoshaConfigError):
        t.index_documents([{"fields": {}}])


def test_namespace_is_required():
    c = KoshaClient("http://kosha.test", api_key="k")
    c._transport = FakeTransport()
    t = AgentTools(c, namespace=None)
    t.namespace = None
    with pytest.raises(KoshaConfigError):
        t.count()


def test_numeric_filter_values_become_strings():
    t, tr = tools()
    t.count(
        {
            "bool": {
                "must": [{"range": {"year": {"gte": 2024, "lt": 2025.5}}}, {"term": {"final": True}}],
                "should": [{"terms": {"n": [1, 2]}}],
                "minimum_should_match": 1,
            }
        }
    )
    assert tr.calls[-1][2]["filter"] == {
        "bool": {
            "must": [{"range": {"year": {"gte": "2024", "lt": "2025.5"}}}, {"term": {"final": True}}],
            "should": [{"terms": {"n": ["1", "2"]}}],
            "minimum_should_match": 1,
        }
    }


def test_count_and_aggregate_everything():
    t, tr = tools({"total_hits": 5})
    assert t.count()["count"] == 5
    assert tr.calls[-1][2]["filter"] == {"match_all": {}}
    t.aggregate({"a": {"terms": {"field": "type"}}})
    assert tr.calls[-1][2]["filter"] == {"match_all": {}}
    t.count(query="nda")
    assert "filter" not in tr.calls[-1][2]


def test_semantic_search_filters_inside_the_knn_probe():
    t, tr = tools({"results": []})
    t.semantic_search("emb", vector=[1.0], filter={"term": {"year": 2024}})
    body = tr.calls[-1][2]
    assert body["knn"]["filter"] == {"term": {"year": "2024"}}
    assert "filter" not in body
    t.semantic_search("emb", query="fees", hybrid=True, filter={"term": {"type": "nda"}})
    body = tr.calls[-1][2]
    assert body["knn"]["filter"] == {"term": {"type": "nda"}}
    assert body["filter"] == {"term": {"type": "nda"}}


def test_filter_pages_with_a_unique_tie_breaker():
    page = {
        "results": [
            {"doc_id": "d1", "fields": [{"name": "date", "field_type": "Keyword", "value": "2024"}]},
            {"doc_id": "d2", "fields": [{"name": "date", "field_type": "Keyword", "value": "2024"}]},
        ]
    }
    t, tr = tools(page)
    out = t.filter(
        {"exists": {"field": "date"}},
        sort=[{"date": {"order": "desc"}}],
        max_results=2,
        include_fields=["title"],
    )
    body = tr.calls[-1][2]
    assert body["sort"] == [{"date": {"order": "desc"}}, {"_id": {"order": "asc"}}]
    assert body["source_includes"] == ["date", "path", "title"]
    assert out["next_search_after"] == ["2024", "d2"]
    # A short page is the last one.
    assert "next_search_after" not in t.filter({"exists": {"field": "date"}}, sort=["date"])


def test_filter_cursor_for_missing_fields_score_and_caller_cursors():
    page = {"results": [{"doc_id": "d7", "score": 1.5, "fields": []}]}
    t, tr = tools(page)
    out = t.filter({"exists": {"field": "x"}}, sort=["date", "_score"], max_results=1)
    assert out["next_search_after"] == ["", "1.5", "d7"]
    # A caller cursor of one value per requested key keeps its sort as is.
    t.filter({"exists": {"field": "x"}}, sort=["date"], search_after=["2024"], max_results=1)
    assert tr.calls[-1][2]["sort"] == ["date"]
    t.filter({"exists": {"field": "x"}}, sort=["date"], search_after=["2024", "d7"], max_results=1)
    assert tr.calls[-1][2]["sort"] == ["date", {"_id": {"order": "asc"}}]


def test_glob_lists_paths_in_order_and_pages():
    hit = {"doc_id": "d1", "score": 0.0, "fields": [HIT["fields"][0]]}
    t, tr = tools({"results": [hit], "total_hits": 4, "total_hits_relation": "eq"})
    out = t.glob("/contracts/**/*.txt", case_insensitive=True, max_results=1)
    body = tr.calls[-1][2]
    assert body["filter"] == {
        "glob": {"path": {"value": "/contracts/**/*.txt", "case_insensitive": True}}
    }
    assert body["sort"] == [{"path": {"order": "asc"}}, {"_id": {"order": "asc"}}]
    assert body["source_includes"] == ["path"]
    assert out["hits"] == [{"id": "d1", "score": 0.0, "path": "/contracts/2024/a.txt", "fields": {}}]
    assert out["next_search_after"] == ["/contracts/2024/a.txt", "d1"]
    t.glob("/a/*", search_after=out["next_search_after"])
    assert tr.calls[-1][2]["search_after"] == ["/contracts/2024/a.txt", "d1"]
    assert tr.calls[-1][2]["filter"] == {"glob": {"path": {"value": "/a/*"}}}
    with pytest.raises(KoshaConfigError):
        t.glob("")


def test_read_bodies():
    t, tr = tools({"text": "two", "start_line": 2})
    assert t.read(id="d1", start_line=2, end_line=3) == {"text": "two", "start_line": 2}
    method, path, body = tr.calls[-1]
    assert (method, path) == ("POST", "v1/namespaces/docs/read")
    assert body == {"field": "body", "id": "d1", "lines": {"start": 2, "end": 3}}
    t.read(path="/a.pdf", page=3, field="content", namespace="other", max_bytes=100)
    assert tr.calls[-1][1] == "v1/namespaces/other/read"
    assert tr.calls[-1][2] == {
        "field": "content",
        "path": "/a.pdf",
        "path_field": "path",
        "page": 3,
        "max_bytes": 100,
    }
    t.read(id="d1", byte_start=4096)
    assert tr.calls[-1][2]["bytes"] == {"start": 4096}
    t.read(id="d1", end_line=5)
    assert tr.calls[-1][2]["lines"] == {"start": 1, "end": 5}
    t.read(id="d1")
    assert tr.calls[-1][2] == {"field": "body", "id": "d1"}


def test_read_rejects_ambiguous_requests():
    t, tr = tools()
    for kwargs in ({}, {"id": "d1", "path": "/a"}, {"id": "d1", "page": 1, "start_line": 1}):
        with pytest.raises(KoshaConfigError):
            t.read(**kwargs)
    assert tr.calls == []


def test_cursor_for_a_list_value_is_the_element_it_sorts_by():
    paths = {"name": "path", "field_type": "Keyword", "value": '["/c/z.pdf", "/a/x.pdf"]'}
    hit = {"doc_id": "d1", "score": 0.0, "fields": [paths]}
    t, _ = tools({"results": [hit], "total_hits": 3, "total_hits_relation": "eq"})
    assert t.glob("/**/*.pdf", max_results=1)["next_search_after"] == ["/a/x.pdf", "d1"]
    out = t.filter({"exists": {"field": "path"}}, sort=[{"path": {"order": "desc"}}], max_results=1)
    assert out["next_search_after"] == ["/c/z.pdf", "d1"]


def test_ls_groups_immediate_subdirectories_and_files():
    hits = [
        {"doc_id": "d1", "score": 0.0, "fields": [{"name": "path", "field_type": "Keyword", "value": "/contracts/2024/msa.pdf"}]},
        {"doc_id": "d2", "score": 0.0, "fields": [{"name": "path", "field_type": "Keyword", "value": "/contracts/2024/nda.pdf"}]},
        {"doc_id": "d3", "score": 0.0, "fields": [{"name": "path", "field_type": "Keyword", "value": "/contracts/2025/sow.pdf"}]},
        {"doc_id": "d4", "score": 0.0, "fields": [{"name": "path", "field_type": "Keyword", "value": "/contracts/readme.md"}]},
    ]
    t, tr = tools({"results": hits, "total_hits": 4, "total_hits_relation": "eq"})
    out = t.ls("contracts")
    assert tr.calls[-1][2]["filter"] == {"prefix": {"path": "/contracts/"}}
    assert out["prefix"] == "/contracts/"
    assert out["truncated"] is False
    assert out["entries"] == [
        {"kind": "dir", "name": "2024", "path": "/contracts/2024/", "count": 2},
        {"kind": "dir", "name": "2025", "path": "/contracts/2025/", "count": 1},
        {"kind": "file", "name": "readme.md", "path": "/contracts/readme.md", "id": "d4"},
    ]


def test_ls_composes_extra_filter_and_respects_limit():
    hits = [
        {"doc_id": "d1", "score": 0.0, "fields": [{"name": "path", "field_type": "Keyword", "value": "/a/1.txt"}]},
        {"doc_id": "d2", "score": 0.0, "fields": [{"name": "path", "field_type": "Keyword", "value": "/b/2.txt"}]},
    ]
    t, tr = tools({"results": hits, "total_hits": 2, "total_hits_relation": "eq"})
    out = t.ls("/", filter={"term": {"status": "final"}}, limit=1)
    assert tr.calls[-1][2]["filter"] == {
        "bool": {"must": [{"prefix": {"path": "/"}}, {"term": {"status": "final"}}]}
    }
    assert out["total_entries"] == 2
    assert len(out["entries"]) == 1
    assert out["truncated"] is True


# ── grep ──────────────────────────────────────────────────────────────────

DOCS = {
    "d1": ("/src/a.py", "import os\n\ndef main():\n    os.exit(1)  # TODO fix\n\n\n\n\nx = 1\n# todo: later\n"),
    "d2": ("/src/b.py", "nothing here\n"),
    "d3": ("/src/c.py", "TODO one\nTODO two\nTODO three\n"),
}


class GrepTransport:
    """Answers search with DOCS (sorted by path) and read with byte cuts of
    ``chunk`` bytes."""

    def __init__(self, docs=DOCS, chunk=None, missing=()):
        self.docs, self.chunk, self.missing, self.calls = docs, chunk, set(missing), []

    def request(self, method, path, body=None, headers=None):  # noqa: ANN001
        self.calls.append((method, path, body))
        if path.endswith("/search"):
            rows = sorted(self.docs.items(), key=lambda kv: (kv[1][0], kv[0]))
            after = body.get("search_after")
            if after:
                rows = [r for r in rows if (r[1][0], r[0]) > (after[0], after[1])]
            rows = rows[: body["max_results"]]
            return {
                "results": [
                    {"doc_id": i, "score": 0.0, "fields": [{"name": "path", "field_type": "Keyword", "value": p}]}
                    for i, (p, _) in rows
                ],
                "total_hits": len(rows),
            }
        assert path.endswith("/read")
        if body["id"] in self.missing:
            from kosha_client import KoshaRequestError

            raise KoshaRequestError(404, "not_found", {"code": "not_found"})
        data = self.docs[body["id"]][1].encode()
        start = body["bytes"]["start"]
        end = len(data) if self.chunk is None else min(len(data), start + self.chunk)
        return {"text": data[start:end].decode(), "byte_end": end, "truncated": end < len(data)}


def grep_tools(**kw):
    c = KoshaClient("http://kosha.test", api_key="k")
    c._transport = GrepTransport(**kw)
    return AgentTools(c, namespace="docs"), c._transport


def test_grep_prints_matches_with_context_like_grep_n_c():
    t, tr = grep_tools()
    out = t.grep("TODO", context=1)
    assert out["files"] == [
        {"id": "d1", "path": "/src/a.py", "match_count": 1, "lines": "3-def main():\n4:    os.exit(1)  # TODO fix\n5-"},
        {"id": "d3", "path": "/src/c.py", "match_count": 3, "lines": "1:TODO one\n2:TODO two\n3:TODO three"},
    ]
    assert out["matched_lines_shown"] == 4 and out["scanned_docs"] == 3
    assert out["truncated"] is False and "next_search_after" not in out
    search = tr.calls[0][2]
    assert search["sort"] == [{"path": {"order": "asc"}}, {"_id": {"order": "asc"}}]
    assert search["filter"] == {"match_all": {}}
    assert search["source_includes"] == ["path"]


def test_grep_separates_distant_groups_and_ignores_case():
    t, _ = grep_tools()
    out = t.grep("todo", case_insensitive=True, context=1, path_glob="/src/a.py")
    assert out["files"][0]["lines"] == "3-def main():\n4:    os.exit(1)  # TODO fix\n5-\n--\n9-x = 1\n10:# todo: later"


def test_grep_regex_uses_re2():
    pytest.importorskip("re2")  # the mcp/hosted extras install it; a bare install may not
    t, _ = grep_tools()
    out = t.grep(r"^TODO (one|three)$", regex=True, context=0)
    assert [f["lines"] for f in out["files"]] == ["1:TODO one\n3:TODO three"]
    # Catastrophic for a backtracking engine; linear in RE2.
    t2, _ = grep_tools(docs={"d": ("/x", "a" * 20000 + "b")})
    assert t2.grep("(a+)+$", regex=True)["files"] == []
    with pytest.raises(KoshaConfigError, match="RE2"):
        t.grep(r"(a)\1", regex=True)
    with pytest.raises(KoshaConfigError):
        t.grep("")


def test_grep_regex_without_re2_says_how_to_get_it(monkeypatch):
    import sys

    monkeypatch.setitem(sys.modules, "re2", None)  # import re2 -> ImportError
    t, _ = grep_tools()
    with pytest.raises(KoshaConfigError, match="google-re2"):
        t.grep("a+", regex=True)
    assert t.grep("TODO one", context=0)["files"][0]["lines"] == "1:TODO one"


def test_grep_scopes_by_glob_filter_and_query():
    t, tr = grep_tools()
    t.grep("x", path_glob="/src/**/*.py", filter={"term": {"lang": "py"}})
    assert tr.calls[0][2]["filter"] == {
        "bool": {"must": [{"glob": {"path": {"value": "/src/**/*.py"}}}, {"term": {"lang": "py"}}]}
    }
    t.grep("x", query="exit handling", max_docs=5)
    body = [c for c in tr.calls if c[1].endswith("/search")][-1][2]
    assert body["query_text"] == "exit handling" and "sort" not in body and body["max_results"] == 5


def test_grep_caps_matches_and_pages_by_documents():
    t, _ = grep_tools()
    out = t.grep("TODO", max_matches=2, context=0)
    # d1 shows its one match, d3 shows one of three; nothing after d3 so no cursor.
    assert [f.get("more_matches") for f in out["files"]] == [None, 2]
    assert out["truncated"] is True
    page1 = t.grep("TODO", max_docs=2, context=0)
    assert page1["next_search_after"] == ["/src/b.py", "d2"]
    page2 = t.grep("TODO", max_docs=2, context=0, search_after=page1["next_search_after"])
    assert [f["id"] for f in page2["files"]] == ["d3"] and "next_search_after" not in page2


def test_grep_stops_early_and_resumes_at_the_first_unscanned_doc():
    docs = {f"d{i}": (f"/f{i}", "hit\n") for i in range(5)}
    t, _ = grep_tools(docs=docs)
    out = t.grep("hit", max_matches=2)
    assert [f["id"] for f in out["files"]] == ["d0", "d1"]
    assert out["scanned_docs"] == 2 and out["next_search_after"] == ["/f1", "d1"]


def test_grep_reads_long_documents_in_chunks_and_skips_missing_fields():
    text = "".join(f"line {i}\n" for i in range(100))
    t, tr = grep_tools(docs={"d1": ("/a", text), "d2": ("/b", "line 7\n")}, chunk=64, missing={"d2"})
    out = t.grep("line 77", context=0)
    assert out["files"] == [{"id": "d1", "path": "/a", "match_count": 1, "lines": "78:line 77"}]
    assert out["skipped_docs"] == ["d2"]
    reads = [c[2] for c in tr.calls if c[1].endswith("/read")]
    assert reads[0] == {"id": "d1", "field": "body", "bytes": {"start": 0}, "max_bytes": 256 * 1024}
    assert [r["bytes"]["start"] for r in reads if r["id"] == "d1"][:3] == [0, 64, 128]


def test_grep_cuts_long_lines():
    t, _ = grep_tools(docs={"d": ("/m", "k" + "x" * 1000)})
    line = t.grep("k")["files"][0]["lines"]
    assert line == "1:k" + "x" * 299 + "…"
