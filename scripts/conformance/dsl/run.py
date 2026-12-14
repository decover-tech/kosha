#!/usr/bin/env python3
"""OpenSearch / Elasticsearch DSL compatibility matrix, checked live.

OpenSearch and Elasticsearch request bodies are translated by kosha-client
(Python, ``clients/python``) into the native ``/v1`` API, and by the server's
``/opensearch/{index}/_search`` routes (#722), which port that translation.
This runner checks every case in ``cases.yaml`` against the client path (and,
with ``--opensearch-py``, that stock opensearch-py on the server routes
answers what the client does) and, when all of them hold, writes the
compatibility matrix:

  docs/compat/opensearch.md     the matrix, for people
  docs/compat/opensearch.json   the same rows, for tools

For each DSL case it translates ``es_body`` with
``KoshaClient._translate_search`` and then:

  supported  the translation succeeds, ``POST /v1/namespaces/{ns}/search``
             answers 200, the case's ``expect`` checks hold and, when the
             translated body is one the reference model covers (text without
             ``fields``, term/terms/range/bool filters, sort, paging), the
             ids, totals and BM25 scores equal ``oracle.py``'s exactly
  partial    the same, and the ``expect`` checks pin the stated divergence
  rejected   the client raises ``KoshaRequestError(400, "unsupported by
             Kosha: ...")`` and sends nothing, or (``rejected_by: server``)
             the server answers 4xx

Index-API cases (``category: index_api``) drive the named KoshaClient method
against the same server; each has a check function in ``API_CHECKS``.

A case whose outcome does not hold fails the run, and the matrix is not
written. The matrix depends only on ``cases.yaml``, never on timings or ids
from the run, so CI regenerates it and fails on any diff
(``.github/workflows/conformance.yml``).

Usage:

  cargo build --release -p kosha-server
  python3 scripts/conformance/dsl/run.py --spawn target/release/kosha-server

  # Against a running server (the docker compose stack, as in CI):
  python3 scripts/conformance/dsl/run.py --host http://localhost:8080 \\
      --api-key sk-kosha-dev

  # Translation checks only, no server (fast; what `make compat-matrix` runs
  # when no server is given):
  python3 scripts/conformance/dsl/run.py --offline

Needs PyYAML (``pip install pyyaml``) and kosha-client, which is imported
from ``clients/python`` in this checkout.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import logging
import os
import random
import sys
import time
import warnings
import traceback
from typing import Any, Callable, Dict, List, Optional, Tuple

HERE = os.path.dirname(os.path.abspath(__file__))
CONFORMANCE = os.path.dirname(HERE)
ROOT = os.path.dirname(os.path.dirname(CONFORMANCE))
CASES_PATH = os.path.join(HERE, "cases.yaml")
DEFAULT_MATRIX = os.path.join(ROOT, "docs", "compat", "opensearch.md")

sys.path.insert(0, CONFORMANCE)
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

import corpus  # noqa: E402
from oracle import Oracle, cursor_for  # noqa: E402

from kosha_client import KoshaClient, KoshaCompatibilityWarning, KoshaRequestError  # noqa: E402


def _load_conformance_run():
    """``scripts/conformance/run.py`` (its HTTP helper and spawned server).

    Loaded by path: this file is also called ``run.py``.
    """
    spec = importlib.util.spec_from_file_location("conformance_run", os.path.join(CONFORMANCE, "run.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


CATEGORIES = ("query", "filter", "aggregation", "sort", "paging", "body_key", "index_api")
CATEGORY_TITLES = {
    "query": "Query DSL",
    "filter": "Filters (bool filter context)",
    "aggregation": "Aggregations",
    "sort": "Sort",
    "paging": "Paging and totals",
    "body_key": "Top-level search body keys",
    "index_api": "Index and document APIs",
}
OUTCOMES = ("supported", "partial", "rejected")
CASE_KEYS = {
    "id", "category", "construct", "kinds", "outcome", "note", "divergence",
    "es_body", "api", "rejected_by", "http_supported", "live", "live_reason", "expect",
}
EXPECT_KEYS = {
    "translated", "translated_absent", "hits", "min_hits", "max_hits",
    "response_nonempty", "response_len", "hits_where", "distinct", "oracle",
}

SEED = 1
DOCS = 400
VECTOR_DIMS = 8
SCORE_REL_TOL = 1e-6

# Translated native bodies the reference model can answer exactly.
ORACLE_KEYS = {
    "query_text", "operator", "max_results", "from", "filter", "sort",
    "search_after", "exact_total_hits", "no_cache",
}
ORACLE_FILTERS = {"term", "terms", "range", "bool", "match_all", "geo_distance", "geo_bounding_box", "geo_polygon"}


# ─── cases ──────────────────────────────────────────────────────────────────


def load_cases(path: str = CASES_PATH) -> List[Dict]:
    """Read and validate ``cases.yaml``. Raises ``ValueError`` on a bad case."""
    try:
        import yaml
    except ImportError:
        raise SystemExit("PyYAML is required: pip install pyyaml") from None

    with open(path, encoding="utf-8") as f:
        cases = yaml.safe_load(f)
    if not isinstance(cases, list):
        raise ValueError("%s: expected a list of cases" % path)
    seen = set()
    for case in cases:
        cid = case.get("id")
        problems = []
        if not cid or cid in seen:
            problems.append("missing or duplicate id")
        seen.add(cid)
        unknown = set(case) - CASE_KEYS
        if unknown:
            problems.append("unknown keys %s" % sorted(unknown))
        if case.get("category") not in CATEGORIES:
            problems.append("category must be one of %s" % (CATEGORIES,))
        if case.get("outcome") not in OUTCOMES:
            problems.append("outcome must be one of %s" % (OUTCOMES,))
        for key in ("construct", "note"):
            if not isinstance(case.get(key), str) or not case[key].strip():
                problems.append("missing %s" % key)
        if case.get("outcome") == "partial" and not case.get("divergence"):
            problems.append("a partial case needs a divergence")
        if case.get("outcome") != "partial" and case.get("divergence"):
            problems.append("only a partial case has a divergence")
        if case.get("category") == "index_api":
            if not case.get("api") or "es_body" in case:
                problems.append("an index_api case has `api` and no `es_body`")
        elif not isinstance(case.get("es_body"), dict) or "api" in case:
            problems.append("a DSL case has an `es_body` object and no `api`")
        if case.get("rejected_by", "client") not in ("client", "server"):
            problems.append("rejected_by must be client or server")
        if "rejected_by" in case and case.get("outcome") != "rejected":
            problems.append("rejected_by only applies to a rejected case")
        if "http_supported" in case:
            if not isinstance(case["http_supported"], bool):
                problems.append("http_supported must be a boolean")
            if case.get("outcome") != "rejected":
                problems.append("http_supported only applies to a rejected case")
        if case.get("live", True) is False and not case.get("live_reason"):
            problems.append("live: false needs a live_reason")
        unknown = set(case.get("expect") or {}) - EXPECT_KEYS
        if unknown:
            problems.append("unknown expect keys %s" % sorted(unknown))
        kinds = case.get("kinds") or []
        if not isinstance(kinds, list):
            problems.append("kinds must be a list")
        elif "es_body" in case:
            keys = _all_keys(case["es_body"])
            missing = [k for k in kinds if k not in keys]
            if missing:
                problems.append("kinds %s do not appear in es_body" % missing)
        if problems:
            raise ValueError("%s: case %r: %s" % (path, cid, "; ".join(problems)))
    return cases


def _all_keys(value: Any) -> set:
    out: set = set()
    if isinstance(value, dict):
        for k, v in value.items():
            out.add(k)
            out |= _all_keys(v)
    elif isinstance(value, list):
        for v in value:
            out |= _all_keys(v)
    return out


_MISSING = object()


def _get(value: Any, path: str) -> Any:
    """``value`` at a dotted path (``a.b.0.c``), or ``_MISSING``."""
    for part in path.split("."):
        if isinstance(value, dict) and part in value:
            value = value[part]
        elif isinstance(value, list) and part.isdigit() and int(part) < len(value):
            value = value[int(part)]
        else:
            return _MISSING
    return value


# ─── checks ─────────────────────────────────────────────────────────────────


class CaseFailed(Exception):
    pass


def _require(ok: bool, message: str) -> None:
    if not ok:
        raise CaseFailed(message)


def check_translation(case: Dict) -> Tuple[Optional[Dict], Optional[str]]:
    """Translate the case and check what translation alone can show.

    Returns ``(translated body, None)``, or ``(None, error message)`` for a
    case the client rejects.
    """
    body = case["es_body"]
    try:
        translated, _ = KoshaClient._translate_search(json.loads(json.dumps(body)))
    except KoshaRequestError as e:
        _require(
            case["outcome"] == "rejected" and case.get("rejected_by", "client") == "client",
            "the client refused it: %s" % e.error,
        )
        _require(e.status_code == 400 and "unsupported by Kosha" in str(e.error), "refused with %s %s" % (e.status_code, e.error))
        return None, str(e.error)
    _require(
        not (case["outcome"] == "rejected" and case.get("rejected_by", "client") == "client"),
        "expected the client to refuse it, but it translated to %s" % json.dumps(translated, sort_keys=True),
    )
    expect = case.get("expect") or {}
    for path, want in (expect.get("translated") or {}).items():
        got = _get(translated, path)
        _require(got == want, "translated %s is %s, want %s" % (path, "missing" if got is _MISSING else json.dumps(got), json.dumps(want)))
    for path in expect.get("translated_absent") or []:
        _require(_get(translated, path) is _MISSING, "translated %s should be absent: %s" % (path, json.dumps(translated)))
    return translated, None


def _filter_kinds(flt: Any) -> set:
    if not isinstance(flt, dict) or len(flt) != 1:
        return {"?"}
    (kind, spec), = flt.items()
    out = {kind}
    if kind == "bool":
        for key in ("must", "must_not", "should"):
            for child in spec.get(key) or []:
                out |= _filter_kinds(child)
    return out


def oracle_able(case: Dict, translated: Dict) -> bool:
    if (case.get("expect") or {}).get("oracle") is False:
        return False
    if set(translated) - ORACLE_KEYS:
        return False
    if "filter" in translated and not _filter_kinds(translated["filter"]) <= ORACLE_FILTERS:
        return False
    return bool(translated.get("query_text") or translated.get("filter"))


def oracle_page(oracle: Oracle, body: Dict) -> Tuple[List, List]:
    """``(every hit, the requested page)`` from the reference model."""
    hits = oracle.hits(body)
    after = body.get("search_after")
    if after:
        sort = body.get("sort") or []
        # String-valued sort keys only (_id, keywords), which is all the
        # cases use.
        hits_after = [h for h in hits if (cursor_for(h, sort) or []) > list(after)]
        start = 0
    else:
        hits_after = hits
        start = body.get("from", 0)
    size = body.get("max_results", 10)
    return hits, hits_after[start : start + size]


class Live:
    """The server side of the run: a seeded namespace and a KoshaClient."""

    def __init__(self, kosha, host: str, api_key: str):
        self.kosha = kosha
        self.host = host
        self.api_key = api_key
        self.oracle = Oracle()
        self.via_opensearch_py = False

    def seed(self) -> None:
        docs = corpus.batch(SEED, 0, DOCS)
        for doc in docs:
            rng = random.Random("emb/%s" % doc["id"])
            vector = [round(rng.uniform(-1, 1), 4) for _ in range(VECTOR_DIMS)]
            doc["fields"].append({"name": "emb", "field_type": "Vector", "value": json.dumps(vector)})
            n = int(doc["id"][1:])
            contacts = [
                {"role": "lead", "owner": corpus.OWNERS[n % 20]},
                {"role": "reviewer", "owner": corpus.OWNERS[(n + 1) % 20]},
            ]
            doc["fields"].append({"name": "contacts", "field_type": "Keyword", "value": json.dumps(contacts)})
        self.kosha.index(docs)
        self.kosha.flush()
        self.oracle.index(docs)
        self.oracle.flush()

    def search(self, translated: Dict, exact: bool):
        body = dict(translated)
        body.setdefault("query_text", "")
        body["no_cache"] = True
        # Everything is flushed; ask for the indexed view the oracle models.
        body.setdefault("consistency", "eventual")
        if exact:
            body.setdefault("exact_total_hits", True)
        return self.kosha.call("POST", self.kosha.ns_path("search"), body)

    def client(self, **kwargs) -> KoshaClient:
        return KoshaClient(hosts=self.host, api_key=self.api_key, **kwargs)

    def opensearch(self):
        """A stock opensearch-py client on the server's `/opensearch` routes (#722)."""
        from opensearchpy import OpenSearch

        return OpenSearch(hosts=[self.host], url_prefix="opensearch", http_auth=("kosha", self.api_key), timeout=30)


def _comparable(response: Dict) -> Dict:
    """An OpenSearch response without what differs between two runs, and
    without hits' ``_index`` (the client names its default namespace there,
    the server the index searched; checked separately) or the client's
    ``__type__`` round-trip hints in ``_source``."""

    def strip(v):
        if isinstance(v, dict):
            return {k: strip(x) for k, x in v.items() if k != "_index" and not k.startswith("__type__")}
        if isinstance(v, list):
            return [strip(x) for x in v]
        return v

    out = strip(json.loads(json.dumps(response)))
    out.pop("took", None)
    out.pop("kosha", None)
    return out


def _same(a, b) -> bool:
    """Equal JSON, floats to within a rounding error."""
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(_same(a[k], b[k]) for k in a)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(_same(x, y) for x, y in zip(a, b))
    if isinstance(a, float) or isinstance(b, float):
        if isinstance(a, (int, float)) and isinstance(b, (int, float)) and not isinstance(a, bool):
            return abs(a - b) <= 1e-9 * max(1.0, abs(a), abs(b))
    return a == b


def check_http(case: Dict, refused: Optional[str], live: Live) -> str:
    """The case through stock opensearch-py on the server's OpenSearch routes
    answers what `KoshaClient` translating it answers."""
    from opensearchpy.exceptions import RequestError

    body = json.loads(json.dumps(case["es_body"]))
    try:
        got = live.opensearch().search(index=live.kosha.ns, body=body)
    except RequestError as e:
        _require(
            case["outcome"] == "rejected" and not case.get("http_supported"),
            "opensearch-py: HTTP 400 %s" % str(e.info)[:300],
        )
        if refused is not None:
            reason = (e.info or {}).get("error", {}).get("reason") if isinstance(e.info, dict) else None
            _require(reason and reason in refused, "server reason %r, client %r" % (reason, refused))
        return "opensearch-py refused it: HTTP 400"
    if case.get("http_supported"):
        _require(isinstance(got, dict) and "hits" in got, "opensearch-py returned %s" % str(got)[:200])
        if "aggs" in body or "aggregations" in body:
            _require("aggregations" in got, "opensearch-py response missing aggregations: %s" % str(got)[:200])
        return "opensearch-py supported it (server-side)"
    _require(case["outcome"] != "rejected", "opensearch-py: expected a 400, got 200")
    want = live.client().search(index=live.kosha.ns, body=json.loads(json.dumps(case["es_body"])))
    for h in got["hits"]["hits"]:
        _require(h.get("_index") == live.kosha.ns, "hit _index %r, want %r" % (h.get("_index"), live.kosha.ns))
    got, want = _comparable(got), _comparable(want)
    _require(got["hits"]["total"] == want["hits"]["total"], "hits.total %s, client %s" % (got["hits"]["total"], want["hits"]["total"]))
    got_ids = [h["_id"] for h in got["hits"]["hits"]]
    want_ids = [h["_id"] for h in want["hits"]["hits"]]
    _require(got_ids == want_ids, "ids %s, client %s" % (got_ids[:5], want_ids[:5]))
    _require(_same(got, want), "response differs from the client's: %s" % _first_difference(got, want))
    return "opensearch-py response equal to KoshaClient's"


def _first_difference(a, b, path: str = "") -> str:
    if isinstance(a, dict) and isinstance(b, dict):
        for k in sorted(set(a) | set(b)):
            if k not in a or k not in b:
                return "%s/%s only in %s" % (path, k, "server" if k in a else "client")
            if not _same(a[k], b[k]):
                return _first_difference(a[k], b[k], "%s/%s" % (path, k))
    if isinstance(a, list) and isinstance(b, list) and len(a) == len(b):
        for i, (x, y) in enumerate(zip(a, b)):
            if not _same(x, y):
                return _first_difference(x, y, "%s/%d" % (path, i))
    return "%s: %s != %s" % (path, json.dumps(a)[:120], json.dumps(b)[:120])


def check_live(case: Dict, translated: Dict, live: Live) -> str:
    use_oracle = oracle_able(case, translated)
    status, out = live.search(translated, exact=use_oracle)
    if case["outcome"] == "rejected":
        _require(400 <= status < 500, "expected the server to refuse it, got HTTP %s" % status)
        return "server refused it: HTTP %s %s" % (status, json.dumps(out)[:200])
    _require(status == 200, "HTTP %s %s" % (status, json.dumps(out)[:300]))
    expect = case.get("expect") or {}
    hits = out.get("results") or []
    total = out.get("total_hits")
    if "hits" in expect:
        _require(total == expect["hits"], "total_hits %s, want %s" % (total, expect["hits"]))
    if "min_hits" in expect:
        _require((total or 0) >= expect["min_hits"], "total_hits %s, want at least %s" % (total, expect["min_hits"]))
    if "max_hits" in expect:
        _require((total or 0) <= expect["max_hits"], "total_hits %s, want at most %s" % (total, expect["max_hits"]))
    shaped = out
    _, context = KoshaClient._translate_search(json.loads(json.dumps(case["es_body"])))
    if context.get("top_hits"):
        # top_hits runs in the client, as further searches: check the
        # OpenSearch-shaped response it builds.
        shaped = live.client().search(index=live.kosha.ns, body=json.loads(json.dumps(case["es_body"])))
    for path in expect.get("response_nonempty") or []:
        got = _get(shaped, path)
        _require(got is not _MISSING and got not in (None, [], {}), "response %s is empty or missing" % path)
    for path, n in (expect.get("response_len") or {}).items():
        got = _get(out, path)
        _require(isinstance(got, list) and len(got) == n, "response %s has %s entries, want %d" % (path, "no" if got is _MISSING else len(got), n))
    for field, want in (expect.get("hits_where") or {}).items():
        for h in hits:
            values = [f["value"] for f in h.get("fields", []) if f["name"] == field]
            _require(want in values, "hit %s has %s=%s, want %s" % (h.get("doc_id"), field, values, want))
    if expect.get("distinct"):
        field = expect["distinct"]
        values = [tuple(f["value"] for f in h.get("fields", []) if f["name"] == field) for h in hits]
        _require(len(values) == len(set(values)), "hits repeat a %s value: %s" % (field, values))
    if not use_oracle:
        return "200, %s hits" % total
    every, page = oracle_page(live.oracle, translated)
    _require(total == len(every), "total_hits %s, reference model %d" % (total, len(every)))
    got_ids = [h["doc_id"] for h in hits]
    want_ids = [h[0] for h in page]
    _require(got_ids == want_ids, "ids %s, reference model %s" % (got_ids[:5], want_ids[:5]))
    by_id = {h[0]: h[1] for h in every}
    for h in hits:
        want = by_id[h["doc_id"]]
        _require(
            abs(h["score"] - want) <= SCORE_REL_TOL * max(1.0, abs(h["score"]), abs(want)),
            "score of %s is %.9g, reference model %.9g" % (h["doc_id"], h["score"], want),
        )
    return "200, %s hits, equal to the reference model" % total


# ─── index API checks ───────────────────────────────────────────────────────


class ApiContext:
    def __init__(self, live: Live, prefix: str):
        self.live = live
        self.prefix = prefix
        self.client = live.client(consistency="strong")
        # Document APIs go through stock opensearch-py under --opensearch-py
        # (#722); index setup stays on KoshaClient.
        self.http = live.via_opensearch_py
        self.docs = live.opensearch() if self.http else self.client
        self.errors: Tuple[type, ...] = (KoshaRequestError,)
        if self.http:
            from opensearchpy import TransportError

            self.errors = (KoshaRequestError, TransportError)

    def ns(self, name: str) -> str:
        return "%s-%s" % (self.prefix, name)


def _fresh(ctx: ApiContext, name: str, mappings: Optional[Dict] = None) -> str:
    ns = ctx.ns(name)
    ctx.docs.indices.delete(index=ns, ignore_unavailable=True)
    body = {"mappings": mappings} if mappings else None
    ctx.docs.indices.create(index=ns, body=body)
    return ns


MAPPINGS = {
    "properties": {
        "title": {"type": "text"},
        "status": {"type": "keyword"},
        "priority": {"type": "long"},
        "author": {"properties": {"name": {"type": "text"}}},
    }
}


def api_indices_create(ctx: ApiContext) -> str:
    ns = ctx.ns("create")
    ctx.docs.indices.delete(index=ns, ignore_unavailable=True)
    out = ctx.docs.indices.create(index=ns, body={"settings": {"number_of_shards": 3}, "mappings": MAPPINGS})
    _require(out.get("acknowledged") is True, "create returned %s" % out)
    props = ctx.docs.indices.get_mapping(index=ns)[ns]["mappings"]["properties"]
    want = {
        "title": {"type": "text"},
        "status": {"type": "keyword"},
        "priority": {"type": "long"},
        "author": {"type": "keyword"},
    }
    _require(props == want, "mapping after create is %s, want %s (the object field as keyword JSON)" % (props, want))
    try:
        ctx.docs.indices.create(index=ns)
        raise CaseFailed("creating an existing index did not fail")
    except ctx.errors as e:
        # OpenSearch answers 400 resource_already_exists_exception.
        want = 400 if ctx.http else 409
        _require(e.status_code == want, "creating an existing index answered %s" % e.status_code)
    bad = ctx.ns("create-analyzer")
    try:
        ctx.docs.indices.create(index=bad, body={"mappings": {"properties": {"t": {"type": "text", "analyzer": "klingon"}}}})
        raise CaseFailed("an analyzer Kosha does not have was accepted; update the case")
    except ctx.errors as e:
        _require(e.status_code == 400, "an unknown analyzer answered %s" % e.status_code)
    return "schema from mappings; object field and settings left out; 409 on re-create; unknown analyzer 400"


def api_indices_exists(ctx: ApiContext) -> str:
    ns = _fresh(ctx, "exists")
    _require(ctx.docs.indices.exists(index=ns) is True, "exists is not True for a created index")
    _require(ctx.docs.indices.exists(index=ctx.ns("never-created")) is False, "exists is not False for a missing index")
    return "True / False"


def api_indices_get_mapping(ctx: ApiContext) -> str:
    ns = _fresh(ctx, "mapping", MAPPINGS)
    got = ctx.docs.indices.get(index=ns)[ns]["mappings"]["properties"]
    _require(got.get("status") == {"type": "keyword"}, "indices.get mapping is %s" % got)
    bare = _fresh(ctx, "mapping-bare")
    props = ctx.docs.indices.get_mapping(index=bare)[bare]["mappings"]["properties"]
    _require(props == {}, "a namespace without a schema has properties %s" % props)
    return "round trip; empty without a schema"


def api_indices_get_settings(ctx: ApiContext) -> str:
    ns = _fresh(ctx, "settings")
    got = ctx.docs.indices.get_settings(index=ns)
    _require(got == {ns: {"settings": {"index": {"provided_name": ns}}}}, "get_settings returned %s" % got)
    return "index name only"


def api_indices_put_mapping(ctx: ApiContext) -> str:
    ns = _fresh(ctx, "put-mapping", MAPPINGS)
    before = ctx.client.indices.get_mapping(ns)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        ack = ctx.client.indices.put_mapping(ns, body={"properties": {"extra": {"type": "keyword"}}})
    _require(ack == {"acknowledged": False}, "put_mapping returned %s" % ack)
    _require(any(issubclass(w.category, KoshaCompatibilityWarning) for w in caught), "put_mapping did not warn")
    _require(ctx.client.indices.get_mapping(ns) == before, "put_mapping changed the mapping")
    return "not applied: warns, acknowledged false (raises under KOSHA_COMPAT_STRICT)"


def _count(client: KoshaClient, ns: str, query: Optional[Dict] = None) -> int:
    return client.count(index=ns, body={"query": query} if query else {"query": {"exists": {"field": "status"}}})["count"]


def api_indices_refresh(ctx: ApiContext) -> str:
    ns = _fresh(ctx, "refresh")
    eventual = ctx.live.client(consistency="eventual")
    eventual.index(index=ns, id="r1", body={"title": "refresh me", "status": "open"})
    out = eventual.indices.refresh(ns)
    _require(out["_shards"]["failed"] == 0, "refresh returned %s" % out)
    _require(_count(eventual, ns) == 1, "the document is not searchable (eventual) after refresh")
    return "visible to an eventual search after refresh"


def api_indices_flush(ctx: ApiContext) -> str:
    ns = _fresh(ctx, "flush")
    out = ctx.docs.indices.flush(index=ns)
    _require(out["_shards"]["failed"] == 0, "flush returned %s" % out)
    return "flush persists buffered writes"


MULTI_FIELD_SETTINGS = {
    "analysis": {"analyzer": {"folders": {"type": "custom", "tokenizer": "path_hierarchy", "filter": ["lowercase"]}}}
}
MULTI_FIELD_MAPPINGS = {
    "properties": {
        "title": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
        "path": {"type": "text", "analyzer": "folders"},
        "n": {"type": "long"},
    }
}


def api_indices_close(ctx: ApiContext) -> str:
    ns = ctx.ns("open-close")
    ctx.docs.indices.delete(index=ns, ignore_unavailable=True)
    ctx.docs.indices.create(index=ns, body={"settings": MULTI_FIELD_SETTINGS, "mappings": MULTI_FIELD_MAPPINGS})
    props = ctx.docs.indices.get_mapping(index=ns)[ns]["mappings"]["properties"]
    _require(props["title"].get("fields") == {"keyword": {"type": "keyword"}}, "multi-field lost: %s" % props)
    _require(props["path"].get("analyzer") == "path_hierarchy", "analyzer lost: %s" % props)
    for i, (title, path) in enumerate(
        [("Data Breach", "/Legal/Contracts/2024"), ("data breach", "/legal/hr"), ("Data Breach", "/finance"), ("Audit", "/legal")]
    ):
        ctx.docs.index(index=ns, id=str(i), body={"title": title, "path": path, "n": i})
    ctx.docs.indices.refresh(index=ns)

    def ids(body: Dict) -> List[str]:
        return [h["_id"] for h in ctx.docs.search(index=ns, body={"size": 10, **body})["hits"]["hits"]]

    _require(sorted(ids({"query": {"term": {"title.keyword": "Data Breach"}}})) == ["0", "2"], "term on .keyword")
    _require(sorted(ids({"query": {"terms": {"title.keyword": ["Audit", "data breach"]}}})) == ["1", "3"], "terms on .keyword")
    _require(ids({"sort": [{"title.keyword": "asc"}, {"n": "asc"}]}) == ["3", "0", "2", "1"], "sort on .keyword")
    aggs = ctx.docs.search(index=ns, body={"size": 0, "aggs": {"t": {"terms": {"field": "title.keyword"}}}})
    buckets = {b["key"]: b["doc_count"] for b in aggs["aggregations"]["t"]["buckets"]}
    _require(buckets == {"Data Breach": 2, "data breach": 1, "Audit": 1}, "terms agg on .keyword: %s" % buckets)
    _require(sorted(ids({"query": {"term": {"path": "/legal"}}})) == ["0", "1", "3"], "path_hierarchy prefix")
    _require(ids({"query": {"term": {"path": "/legal/contracts"}}}) == ["0"], "path_hierarchy prefix")
    with warnings.catch_warnings():
        warnings.simplefilter("error", KoshaCompatibilityWarning)
        closed = ctx.docs.indices.close(index=ns)
        opened = ctx.docs.indices.open(index=ns)
        settings = ctx.docs.indices.put_settings(index=ns, body={"index": {"knn": True, "refresh_interval": "1s"}})
    _require(closed.get("acknowledged") and opened.get("acknowledged") and settings.get("acknowledged"), "not acknowledged")
    _require(ctx.docs.indices.exists(index=ns) and ids({}), "close changed the index")
    return "multi-field and path_hierarchy round-trip; open/close/put_settings acknowledged no-ops"


def api_indices_delete(ctx: ApiContext) -> str:
    ns = _fresh(ctx, "delete")
    _require(ctx.docs.indices.delete(index=ns) == {"acknowledged": True}, "delete not acknowledged")
    _require(ctx.docs.indices.exists(index=ns) is False, "index still exists after delete")
    try:
        ctx.docs.indices.delete(index=ns)
        raise CaseFailed("deleting a missing index did not fail")
    except ctx.errors as e:
        _require(e.status_code == 404, "deleting a missing index answered %s" % e.status_code)
    ctx.docs.indices.delete(index=ns, ignore_unavailable=True)
    return "deleted; 404 when missing unless ignore_unavailable"


def api_index(ctx: ApiContext) -> str:
    ns = _fresh(ctx, "index")
    out = ctx.docs.index(index=ns, id="a", body={"title": "first", "status": "open", "priority": 2}, refresh=True)
    _require(out["_id"] == "a", "index returned %s" % out)
    out = ctx.docs.index(index=ns, id="a", body={"title": "second", "status": "closed", "priority": 3}, refresh=True)
    got = ctx.docs.get(index=ns, id="a")
    _require(got["found"] and got["_source"].get("title") == "second", "get after upsert returned %s" % got)
    _require(_count(ctx.docs, ns) == 1, "upsert left two documents")
    if not ctx.http:
        return "upsert by id, visible on return"
    _require(out["result"] == "updated", "re-index answered %s" % out)
    auto = ctx.docs.index(index=ns, body={"title": "no id"}, refresh=True)
    _require(auto["result"] == "created" and len(auto["_id"]) == 20, "index without an id answered %s" % auto)
    try:
        ctx.docs.create(index=ns, id="a", body={"title": "again"})
        raise CaseFailed("_create of an existing id did not fail")
    except ctx.errors as e:
        _require(e.status_code == 409, "_create of an existing id answered %s" % e.status_code)
    return "upsert by id, visible on return; generated ids; _create 409 on an existing id"


def api_bulk(ctx: ApiContext) -> str:
    ns = _fresh(ctx, "bulk")
    body = []
    for i in range(5):
        body += [{"index": {"_id": "b%d" % i}}, {"title": "bulk %d" % i, "status": "open"}]
    body += [{"update": {"_id": "b0"}}, {"doc": {"status": "closed"}}]
    body += [{"delete": {"_id": "b1"}}]
    body += [{"update": {"_id": "b2"}}, {"script": {"source": "ctx._source.status = params.s", "params": {"s": "x"}}, "upsert": {"status": "u"}}]
    body += [{"update": {"_id": "b9"}}, {"script": {"source": "ctx._source.status = 'x'"}, "upsert": {"status": "new"}}]
    body += [{"update": {"_id": "b3"}}, {"script": {"source": "ctx._source.n = ctx._source.getClass()"}}]
    out = ctx.docs.bulk(body=body, index=ns, refresh=True)
    deletes = [item["delete"] for item in out["items"] if "delete" in item]
    _require(out["errors"] is True and len(deletes) == 1, "bulk items %s" % out["items"])
    # KoshaClient answers a bulk delete 501; the server applies it.
    _require(deletes[0]["status"] == (200 if ctx.http else 501), "bulk delete item %s" % deletes[0])
    scripted = [item["update"] for item in out["items"] if "update" in item][1:]
    _require([s["status"] for s in scripted] == [200, 201, 400], "scripted update items %s" % scripted)
    _require("getClass" in scripted[2]["error"]["reason"], "unsupported script item %s" % scripted[2])
    left = 5 if ctx.http else 6
    _require(_count(ctx.docs, ns) == left, "bulk did not leave %d documents" % left)
    _require(_count(ctx.docs, ns, {"term": {"status": "closed"}}) == 1, "bulk update did not merge")
    got = ctx.docs.get(index=ns, id="b2")["_source"]
    _require("script" not in got and "upsert" not in got and got.get("status") == "x", "scripted update wrote %s" % got)
    _require(ctx.docs.get(index=ns, id="b9")["_source"].get("status") == "new", "upsert did not insert")
    _require(ctx.docs.get(index=ns, id="b3")["_source"].get("status") == "open", "a refused script wrote")
    deleted = "delete applied" if ctx.http else "delete item 501"
    return "index + update applied; scripted update and upsert run on the server; refused script item 400; " + deleted


def api_get(ctx: ApiContext) -> str:
    ns = _fresh(ctx, "get")
    ctx.docs.index(index=ns, id="g1", body={"title": "get me", "status": "open"}, refresh=True)
    got = ctx.docs.get(index=ns, id="g1")
    _require(got["found"] is True and got["_source"]["status"] == "open", "get returned %s" % got)
    many = ctx.docs.mget(index=ns, body={"ids": ["g1", "nope"]})
    _require([d["found"] for d in many["docs"]] == [True, False], "mget returned %s" % many)
    if not ctx.http:
        missing = ctx.docs.get(index=ns, id="nope")
        _require(missing["found"] is False, "get of a missing id returned %s" % missing)
        return "found / found:false (no NotFoundError)"
    from opensearchpy import NotFoundError

    try:
        ctx.docs.get(index=ns, id="nope")
        raise CaseFailed("get of a missing id did not raise NotFoundError")
    except NotFoundError:
        pass
    only = ctx.docs.get(index=ns, id="g1", _source_includes="status")["_source"]
    _require(only == {"status": "open"}, "_source_includes returned %s" % only)
    docs = ctx.docs.mget(body={"docs": [{"_index": ns, "_id": "g1", "_source": ["title"]}]})["docs"]
    _require(docs[0]["_source"] == {"title": "get me"}, "mget docs form returned %s" % docs)
    _require(ctx.docs.delete(index=ns, id="g1", refresh=True)["result"] == "deleted", "delete did not answer deleted")
    _require(ctx.docs.exists(index=ns, id="g1") is False, "a deleted document still exists")
    try:
        ctx.docs.delete(index=ns, id="g1")
        raise CaseFailed("deleting a missing document did not raise NotFoundError")
    except NotFoundError:
        pass
    return "found; 404 NotFoundError when missing; _source filters; mget docs form; delete"


def api_count(ctx: ApiContext) -> str:
    ns = _fresh(ctx, "count")
    ctx.docs.bulk(
        body=[x for i in range(6) for x in ({"index": {"_id": "c%d" % i}}, {"status": "open" if i % 2 else "closed"})],
        index=ns,
        refresh=True,
    )
    _require(_count(ctx.docs, ns) == 6, "count of all is not 6")
    _require(_count(ctx.docs, ns, {"term": {"status": "open"}}) == 3, "count with a query is not 3")
    bare = ctx.docs.count(index=ns)["count"]
    _require(bare == 6, "count without a query is %s, want 6" % bare)
    every = _count(ctx.docs, ns, {"bool": {"filter": [{"match_all": {}}]}})
    _require(every == 6, "count with a match_all filter is %s, want 6" % every)
    return "exact, with or without a query"


def api_msearch(ctx: ApiContext) -> str:
    ns = _fresh(ctx, "msearch")
    ctx.docs.index(index=ns, id="m1", body={"title": "alpha", "status": "open"}, refresh=True)
    out = ctx.docs.msearch(
        index=ns,
        body=[{}, {"query": {"match": {"title": "alpha"}}}, {}, {"query": {"more_like_this": {"like": "alpha"}}}],
    )
    statuses = [r["status"] for r in out["responses"]]
    _require(statuses == [200, 400], "msearch statuses %s" % statuses)
    _require(out["responses"][0]["hits"]["total"]["value"] == 1, "msearch first response %s" % out["responses"][0])
    return "one response per search; a refused one is an error item"


def api_search(ctx: ApiContext) -> str:
    ns = _fresh(ctx, "search")
    ctx.docs.index(index=ns, id="s1", body={"title": "breach of contract", "status": "open"}, refresh=True)
    out = ctx.docs.search(index=ns, body={"query": {"bool": {"must": [{"match": {"title": "breach"}}], "filter": [{"term": {"status": "open"}}]}}})
    hits = out["hits"]["hits"]
    _require([h["_id"] for h in hits] == ["s1"] and hits[0]["_source"]["status"] == "open", "search returned %s" % out["hits"])
    return "OpenSearch-shaped response"


def api_update(ctx: ApiContext) -> str:
    ns = _fresh(ctx, "update")
    ctx.docs.index(index=ns, id="u1", body={"title": "keep me", "status": "open"}, refresh=True)
    ctx.docs.update(index=ns, id="u1", body={"doc": {"status": "closed"}})
    ctx.docs.indices.refresh(index=ns)
    got = ctx.docs.get(index=ns, id="u1")["_source"]
    _require(got.get("status") == "closed" and got.get("title") == "keep me", "after update: %s" % got)
    # Real-world update scripts (#719), each checked against what OpenSearch
    # leaves in _source.
    ctx.docs.index(index=ns, id="u2", body={"tags": ["a", "old", "a"], "path": "/old/x_y", "n": 1, "contacts": [{"id": 1, "name": "A"}]}, refresh=True)
    script = (
        "if (!ctx._source.tags.contains(params.tag)) { ctx._source.tags.add(params.tag) } "
        "ctx._source.tags.removeIf(t -> t == 'old'); "
        "ctx._source.tags = ctx._source.tags.stream().distinct().collect(Collectors.toList()); "
        "if (ctx._source.path.startsWith('/old/')) { ctx._source.path = '/new/' + ctx._source.path.substring(5).replace('_', '-') } "
        "ctx._source.n += 1; "
        "for (def c : params.contacts) { boolean found = false; "
        "for (def e : ctx._source.contacts) { if (e.id == c.id) { e.putAll(c); found = true } } "
        "if (!found) { ctx._source.contacts.add(c) } }"
    )
    params = {"tag": "b", "contacts": [{"id": 1, "role": "owner"}, {"id": 2, "name": "B"}]}
    out = ctx.docs.update(index=ns, id="u2", body={"script": {"source": script, "params": params}}, refresh=True)
    _require(out["result"] == "updated", "scripted update answered %s" % out)
    got = ctx.docs.get(index=ns, id="u2")["_source"]
    want = {"tags": ["a", "b"], "path": "/new/x-y", "n": 2, "contacts": [{"id": 1, "name": "A", "role": "owner"}, {"id": 2, "name": "B"}]}
    _require(all(got.get(k) == v for k, v in want.items()), "after the script: %s" % got)
    noop = "if (ctx._source.n >= params.max) { ctx.op = 'noop' } else { ctx._source.n++ }"
    out = ctx.docs.update(index=ns, id="u2", body={"script": {"source": noop, "params": {"max": 2}}})
    _require(out["result"] == "noop", "a conditional noop answered %s" % out)
    out = ctx.docs.update(index=ns, id="u3", body={"script": {"source": "ctx._source.n += 1"}, "upsert": {"n": 0}}, refresh=True)
    _require(out["result"] == "created" and ctx.docs.get(index=ns, id="u3")["_source"].get("n") == 0, "upsert: %s" % out)
    out = ctx.docs.update(
        index=ns, id="u4", body={"scripted_upsert": True, "script": {"source": "ctx._source.n = params.v", "params": {"v": 7}}, "upsert": {}}, refresh=True
    )
    _require(out["result"] == "created" and ctx.docs.get(index=ns, id="u4")["_source"].get("n") == 7, "scripted upsert: %s" % out)
    for bad in ("ctx._source.n = ctx._source.getClass()", "try { ctx._source.n = 1 } catch (Exception e) {}"):
        try:
            ctx.docs.update(index=ns, id="u2", body={"script": {"source": bad}})
            raise CaseFailed("an unsupported script was not refused: %s" % bad)
        except ctx.errors as e:
            _require(e.status_code == 400, "an unsupported script answered %s" % e.status_code)
    try:
        ctx.docs.update(index=ns, id="u2", body={"script": {"source": "ctx._source.n = 9; ctx._source.x.y = 1"}})
        raise CaseFailed("a failing script was not refused")
    except ctx.errors as e:
        _require(e.status_code == 400, "a failing script answered %s" % e.status_code)
    ctx.docs.indices.refresh(index=ns)
    _require(ctx.docs.get(index=ns, id="u2")["_source"].get("n") == 2, "a failing script partly applied")
    return "partial doc merged; arrays, conditionals, noop, strings, object merge, upsert, scripted_upsert run on the server; unsupported scripts 400, nothing applied"


def api_delete_by_query(ctx: ApiContext) -> str:
    ns = _fresh(ctx, "dbq")
    ctx.docs.bulk(
        body=[x for i in range(4) for x in ({"index": {"_id": "x%d" % i}}, {"title": "w %d" % i, "status": "open" if i < 3 else "closed"})],
        index=ns,
        refresh=True,
    )
    out = ctx.docs.delete_by_query(index=ns, body={"query": {"term": {"status": "open"}}})
    _require(out["deleted"] == 3, "delete_by_query returned %s" % out)
    _require(_count(ctx.docs, ns) == 1, "documents left after delete_by_query")
    try:
        ctx.docs.delete_by_query(index=ns, body={"query": {"match": {"title": "w"}}})
        raise CaseFailed("a text query was not refused")
    except ctx.errors as e:
        _require(e.status_code == 400, "a text query answered %s" % e.status_code)
    return "filter queries delete; text queries refused"


def api_update_by_query(ctx: ApiContext) -> str:
    ns = _fresh(ctx, "ubq")
    ctx.docs.bulk(
        body=[x for i in range(3) for x in ({"index": {"_id": "y%d" % i}}, {"title": "t %d" % i, "status": "open"})],
        index=ns,
        refresh=True,
    )
    out = ctx.docs.update_by_query(
        index=ns,
        body={"query": {"term": {"status": "open"}}, "script": {"source": "ctx._source.status = 'closed'"}},
    )
    _require(out.get("updated") == 3, "update_by_query returned %s" % out)
    task = ctx.docs.update_by_query(
        index=ns,
        body={"query": {"term": {"status": "closed"}}, "script": {"source": "ctx._source.status = 'archived'"}},
        wait_for_completion=False,
    )["task"]
    deadline = time.time() + 30
    status = ctx.docs.tasks.get(task_id=task)
    while not status.get("completed") and time.time() < deadline:
        time.sleep(0.2)
        status = ctx.docs.tasks.get(task_id=task)
    _require(status.get("completed") and "error" not in status, "task ended as %s" % status)
    out = ctx.docs.update_by_query(
        index=ns,
        body={
            "query": {"term": {"status": "archived"}},
            "script": {"source": "if (ctx._source.title == params.t) { ctx._source.status = 'kept' } else { ctx.op = 'noop' }", "params": {"t": "t 1"}},
        },
    )
    _require(out.get("updated") == 1 and out.get("noops", out.get("noop")) == 2, "a conditional update_by_query returned %s" % out)
    try:
        ctx.docs.update_by_query(index=ns, body={"query": {"term": {"status": "archived"}}, "script": {"source": "ctx._source.getClass()"}})
        raise CaseFailed("an unsupported script was not refused")
    except ctx.errors as e:
        _require(e.status_code == 400, "an unsupported script answered %s" % e.status_code)
    ctx.docs.indices.refresh(index=ns)
    _require(_count(ctx.docs, ns, {"term": {"status": "archived"}}) == 2, "a refused script wrote")
    return "scripts run on the server per document; noop counted; task polling; unsupported scripts refused, nothing written"


def api_scroll(ctx: ApiContext) -> str:
    ns = _fresh(ctx, "scroll")
    ctx.docs.bulk(
        body=[x for i in range(5) for x in ({"index": {"_id": "s%d" % i}}, {"n": i})],
        index=ns,
        refresh=True,
    )
    page = ctx.docs.search(index=ns, body={"size": 2, "sort": [{"n": "asc"}]}, scroll="1m")
    _require(page["hits"]["total"]["value"] == 5, "a scroll's first page counted %s" % page["hits"]["total"])
    seen = [h["_id"] for h in page["hits"]["hits"]]
    sid = page["_scroll_id"]
    for _ in range(5):
        page = ctx.docs.scroll(body={"scroll_id": sid, "scroll": "1m"})
        if not page["hits"]["hits"]:
            break
        seen += [h["_id"] for h in page["hits"]["hits"]]
        sid = page["_scroll_id"]
    _require(seen == ["s%d" % i for i in range(5)], "scroll pages returned %s" % seen)
    _require(ctx.docs.clear_scroll(body={"scroll_id": [sid]}).get("succeeded") is True, "clear_scroll did not succeed")
    try:
        ctx.docs.scroll(body={"scroll_id": "x", "scroll": "1m"})
        raise CaseFailed("a malformed scroll id was accepted")
    except ctx.errors as e:
        _require(e.status_code in (400, 404), "a malformed scroll id answered %s" % e.status_code)

    pit = ctx.docs.create_pit(index=ns, keep_alive="1m")["pit_id"]
    seen, after = [], None
    for _ in range(5):
        body = {"size": 2, "sort": [{"n": "asc"}], "pit": {"id": pit, "keep_alive": "1m"}}
        if after is not None:
            body["search_after"] = after
        page = ctx.docs.search(body=body)
        hits = page["hits"]["hits"]
        if not hits:
            break
        seen += [h["_id"] for h in hits]
        pit, after = page["pit_id"], hits[-1]["sort"]
    _require(seen == ["s%d" % i for i in range(5)], "point-in-time pages returned %s" % seen)
    out = ctx.docs.delete_pit(body={"pit_id": [pit]})
    _require(out["pits"][0]["successful"] is True, "delete_pit returned %s" % out)
    _require("pits" in ctx.docs.delete_all_pits(), "delete_all_pits has no pits")
    return "scroll and point-in-time pages walk every match once; malformed ids refused"


def api_ping(ctx: ApiContext) -> str:
    _require(ctx.client.ping() is True, "ping is not True")
    _require(KoshaClient(hosts="http://127.0.0.1:9", timeout=2).ping() is False, "ping of a closed port is not False")
    return "True / False"


# ES client methods that KoshaClient does not have.
NOT_IMPLEMENTED = (
    "delete", "exists", "create", "reindex", "search_template", "open_point_in_time",
    "explain", "termvectors", "field_caps",
)
NOT_IMPLEMENTED_INDICES = ("analyze", "put_alias", "get_alias", "update_aliases", "forcemerge", "stats")


def api_not_implemented(ctx: Optional[ApiContext]) -> str:
    from kosha_client.client import IndexOps

    present = [m for m in NOT_IMPLEMENTED if hasattr(KoshaClient, m)]
    present += ["indices." + m for m in NOT_IMPLEMENTED_INDICES if hasattr(IndexOps, m)]
    _require(not present, "now implemented, update the case: %s" % present)
    return "absent"


API_CHECKS: Dict[str, Callable[[ApiContext], str]] = {
    "indices.create": api_indices_create,
    "indices.exists": api_indices_exists,
    "indices.get_mapping": api_indices_get_mapping,
    "indices.get_settings": api_indices_get_settings,
    "indices.put_mapping": api_indices_put_mapping,
    "indices.refresh": api_indices_refresh,
    "indices.flush": api_indices_flush,
    "indices.close": api_indices_close,
    "indices.delete": api_indices_delete,
    "index": api_index,
    "bulk": api_bulk,
    "get": api_get,
    "count": api_count,
    "msearch": api_msearch,
    "search": api_search,
    "update": api_update,
    "delete_by_query": api_delete_by_query,
    "update_by_query": api_update_by_query,
    "scroll": api_scroll,
    "ping": api_ping,
    "not_implemented": api_not_implemented,
}


# ─── running ────────────────────────────────────────────────────────────────


def run_case(case: Dict, live: Optional[Live], api_ctx: Optional[ApiContext]) -> Tuple[str, str]:
    """``(result, detail)``; result is pass, fail or translation-only."""
    try:
        if case["category"] == "index_api":
            check = API_CHECKS.get(case["api"])
            _require(check is not None, "no API_CHECKS entry for %r" % case["api"])
            if case["api"] == "not_implemented":
                return "pass", check(api_ctx)
            if api_ctx is None:
                return "translation-only", "needs a server"
            return "pass", check(api_ctx)
        translated, refused = check_translation(case)
        if live is not None and live.via_opensearch_py and case.get("live", True) is not False:
            return "pass", check_http(case, refused, live)
        if refused is not None:
            return "pass", "client refused it: %s" % refused
        if live is None or case.get("live", True) is False:
            return "translation-only", case.get("live_reason") or "offline"
        return "pass", check_live(case, translated, live)
    except CaseFailed as e:
        return "fail", str(e)
    except Exception as e:  # a crash in a check is a failure, with the trace
        return "fail", "%s: %s\n%s" % (type(e).__name__, e, traceback.format_exc(limit=3))


def run(cases: List[Dict], live: Optional[Live], api_ctx: Optional[ApiContext]) -> List[Dict]:
    rows = []
    for case in cases:
        result, detail = run_case(case, live, api_ctx)
        rows.append({"id": case["id"], "result": result, "detail": detail})
        mark = {"pass": "ok  ", "fail": "FAIL", "translation-only": "xlat"}[result]
        print("  %s %-38s %-9s %s" % (mark, case["id"], case["outcome"], detail.splitlines()[0][:110] if detail else ""))
    return rows


# ─── rendering ──────────────────────────────────────────────────────────────

DESCRIBES = (
    "kosha-client (Python): its translation of OpenSearch / Elasticsearch "
    "request bodies into Kosha's native /v1 API, and how that API answers "
    "them. The server's /opensearch/{index}/_search, _count and _msearch "
    "routes translate the same way (checked with stock opensearch-py). "
    "The TypeScript and Go SDKs send native /v1 bodies only and do not "
    "translate the DSL."
)


def verification(case: Dict) -> str:
    """How the run checks a case; a function of the case alone, so the
    rendered matrix does not depend on the run.

    exact   live, and ids, totals and BM25 scores equal the reference model
    live    live, with the case's own checks
    client  in the client only: refusals, rows not run live, absent methods
    """
    if case["category"] == "index_api":
        return "client" if case["api"] == "not_implemented" else "live"
    if case.get("live", True) is False:
        return "client"
    try:
        translated, _ = KoshaClient._translate_search(json.loads(json.dumps(case["es_body"])))
    except KoshaRequestError:
        return "client"
    return "exact" if oracle_able(case, translated) else "live"


def _cell(text: str) -> str:
    return " ".join(str(text).split()).replace("|", "\\|")


def render_json(cases: List[Dict]) -> str:
    out = {
        "describes": DESCRIBES,
        "generated_from": "scripts/conformance/dsl/cases.yaml",
        "generated_by": "scripts/conformance/dsl/run.py",
        "summary": _summary(cases),
        "cases": [],
    }
    for case in cases:
        row = {
            "id": case["id"],
            "category": case["category"],
            "construct": case["construct"],
            "outcome": case["outcome"],
            "note": " ".join(case["note"].split()),
        }
        if case.get("divergence"):
            row["divergence"] = " ".join(case["divergence"].split())
        if case["outcome"] == "rejected":
            row["rejected_by"] = case.get("rejected_by", "client")
        row["verified"] = verification(case)
        if "es_body" in case:
            row["es_body"] = case["es_body"]
        else:
            row["api"] = case["api"]
        out["cases"].append(row)
    return json.dumps(out, indent=2, sort_keys=False, ensure_ascii=False) + "\n"


def _summary(cases: List[Dict]) -> Dict[str, Dict[str, int]]:
    summary: Dict[str, Dict[str, int]] = {}
    for category in CATEGORIES:
        mine = [c for c in cases if c["category"] == category]
        summary[category] = {o: sum(1 for c in mine if c["outcome"] == o) for o in OUTCOMES}
    return summary


def render_markdown(cases: List[Dict]) -> str:
    lines = [
        "# OpenSearch / Elasticsearch compatibility",
        "",
        "<!-- GENERATED FILE: do not edit by hand. Source: scripts/conformance/dsl/cases.yaml.",
        "     Regenerate with `make compat-matrix`; CI fails when this file is stale. -->",
        "",
        "**What this describes:** kosha-client (Python) and the native `/v1` API. `KoshaClient`",
        "(`clients/python`) translates OpenSearch and Elasticsearch request bodies into native `/v1`",
        "requests, and this matrix says what that translation does with each construct. The server's",
        "`/opensearch/{index}/_search`, `_count` and `_msearch` routes translate the same way: CI runs",
        "every search row through stock `opensearch-py` against them too. The TypeScript and Go SDKs send",
        "native `/v1` bodies only; they do not translate the DSL, so this matrix does not apply to them.",
        "",
        "Every row is a case in [`scripts/conformance/dsl/cases.yaml`](../../scripts/conformance/dsl/cases.yaml).",
        "The conformance workflow translates each case with the client, sends it to a live server",
        "built from the same commit, checks the outcome below (and, where the reference model covers",
        "it, the exact ids, totals and BM25 scores), and fails if this page is out of date.",
        "Machine-readable copy: [`opensearch.json`](opensearch.json).",
        "",
        "| Status | Meaning |",
        "| --- | --- |",
        "| supported | Translated, and answered as Elasticsearch answers it: the same matching documents, with Kosha's BM25 ranking. |",
        "| partial | Runs, with the divergence stated in the row. |",
        "| rejected | Refused with HTTP 400 `unsupported by Kosha: ...` before anything is sent (*client*), or refused by the server (*server*). A clause is never dropped silently except where a partial row says so. |",
        "",
        "| Checked | How CI checks the row |",
        "| --- | --- |",
        "| exact | Run against a live server; ids, total hits and BM25 scores equal the reference model (`scripts/conformance/oracle.py`) exactly. |",
        "| live | Run against a live server, with the row's own checks (the translated body, hit counts, response fields, the divergence where it can be observed). |",
        "| client | Checked in the client only: refusals happen before anything is sent; other rows need something CI does not run, such as an embedding model. |",
        "",
        "Migrating from Elasticsearch or OpenSearch: see [the migration guide](../migration/from-elasticsearch.md).",
        "",
        "## Summary",
        "",
        "| Area | Supported | Partial | Rejected |",
        "| --- | ---: | ---: | ---: |",
    ]
    summary = _summary(cases)
    for category in CATEGORIES:
        s = summary[category]
        lines.append("| [%s](#%s) | %d | %d | %d |" % (CATEGORY_TITLES[category], _anchor(CATEGORY_TITLES[category]), s["supported"], s["partial"], s["rejected"]))
    for category in CATEGORIES:
        lines += ["", "## %s" % CATEGORY_TITLES[category], "", "| Construct | Status | Notes | Checked | Case |", "| --- | --- | --- | --- | --- |"]
        for case in (c for c in cases if c["category"] == category):
            status = case["outcome"]
            if status == "rejected":
                status += " (%s)" % case.get("rejected_by", "client")
            notes = _cell(case["note"])
            if case.get("divergence"):
                notes += " **Divergence:** " + _cell(case["divergence"])
            if case.get("live", True) is False:
                notes += " *Not run live: %s.*" % _cell(case["live_reason"])
            lines.append("| %s | %s | %s | %s | `%s` |" % (_cell(case["construct"]), status, notes, verification(case), case["id"]))
    return "\n".join(lines) + "\n"


def _anchor(title: str) -> str:
    return "".join(ch for ch in title.lower().replace(" ", "-") if ch.isalnum() or ch == "-")


def write_outputs(cases: List[Dict], matrix_path: str, json_path: str) -> None:
    for path, text in ((matrix_path, render_markdown(cases)), (json_path, render_json(cases))):
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            f.write(text)
        print("wrote %s" % os.path.relpath(path, ROOT))


# ─── main ───────────────────────────────────────────────────────────────────


def main(argv: Optional[List[str]] = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    target = p.add_mutually_exclusive_group(required=True)
    target.add_argument("--spawn", metavar="BINARY", help="start this kosha-server binary with a throwaway data dir")
    target.add_argument("--host", help="URL of an already-running server")
    target.add_argument("--offline", action="store_true", help="translation checks only; no server")
    p.add_argument("--api-key", default=os.environ.get("KOSHA_API_KEY", "sk-conformance"))
    p.add_argument("--admin-key", default=os.environ.get("KOSHA_ADMIN_API_KEY", "sk-conformance-admin"))
    p.add_argument("--port", type=int, default=18081, help="port for --spawn")
    p.add_argument("--namespace", help="default: dsl-<unix time>")
    p.add_argument("--matrix-out", default=DEFAULT_MATRIX, help="Markdown matrix (default docs/compat/opensearch.md)")
    p.add_argument("--json-out", help="JSON matrix (default: --matrix-out with .json)")
    p.add_argument("--no-write", action="store_true", help="check the cases, write nothing")
    p.add_argument("--out", help="write a JSON report of the run here")
    p.add_argument("--keep", action="store_true", help="keep the --spawn data dir and log")
    p.add_argument(
        "--opensearch-py",
        action="store_true",
        help="run the search cases through stock opensearch-py on the server's /opensearch routes",
    )
    args = p.parse_args(argv)
    json_out = args.json_out or os.path.splitext(args.matrix_out)[0] + ".json"

    # The index-API checks provoke 404s and 409s on purpose; the client logs
    # each one as a warning.
    logging.getLogger("kosha_client").setLevel(logging.ERROR)
    cases = load_cases()
    print("%d cases from %s" % (len(cases), os.path.relpath(CASES_PATH, ROOT)))
    spawned = None
    live = api_ctx = None
    try:
        if not args.offline:
            helpers = _load_conformance_run()
            ns = args.namespace or "dsl-%d" % int(time.time())
            if args.spawn:
                spawned = helpers.Spawned(args.spawn, args.port, args.api_key, args.admin_key, None)
                spawned.start()
                host = "http://127.0.0.1:%d" % args.port
            else:
                host = args.host.rstrip("/")
            kosha = helpers.Kosha(host, args.api_key, ns, args.admin_key, "default")
            kosha.wait_healthy()
            live = Live(kosha, host, args.api_key)
            live.via_opensearch_py = args.opensearch_py
            live.seed()
            api_ctx = ApiContext(live, ns)
            print("namespace %s: %d documents, one segment" % (ns, DOCS))
        rows = run(cases, live, api_ctx)
    finally:
        if spawned:
            spawned.cleanup(args.keep)

    failed = [r for r in rows if r["result"] == "fail"]
    counts = {k: sum(1 for r in rows if r["result"] == k) for k in ("pass", "fail", "translation-only")}
    print("\nTOTAL %(pass)d pass, %(fail)d fail, %(translation-only)d translation only" % counts)
    if args.out:
        with open(args.out, "w") as f:
            json.dump({"summary": counts, "cases": rows}, f, indent=1)
    if failed:
        print("\nFAILED (the matrix was not written):")
        for r in failed:
            print("  %s: %s" % (r["id"], r["detail"]))
        return 1
    if not args.no_write:
        write_outputs(cases, args.matrix_out, json_out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
