"""A synthetic application corpus for the replay harness (#723).

Stands in for a captured request corpus until one is available: an index of
case-management documents and the requests a typical search application
sends against it (search pages, filters, aggregations, scroll walks, partial
updates, scripted updates and by-query writes). Deterministic for a seed.

A captured corpus uses the same shape, one JSON object per line:

    {"id": "...", "construct": "...", "op": "search", "body": {...}, "params": {...}}

``op`` is one of ``search``, ``count``, ``scroll``, ``update``, ``bulk``,
``update_by_query`` and ``delete_by_query``; ``doc_id`` names the document
for ``update``.
"""

import random
from typing import Dict, Iterator, List

MAPPINGS = {
    "properties": {
        "title": {"type": "text"},
        "body": {"type": "text"},
        "status": {"type": "keyword"},
        "tags": {"type": "keyword"},
        "owner": {"type": "keyword"},
        "priority": {"type": "integer"},
        "amount": {"type": "double"},
        "created": {"type": "date"},
    }
}

WORDS = (
    "contract breach notice lease renewal payment dispute invoice audit "
    "claim settlement court filing deadline vendor supplier warranty "
    "termination clause liability insurance review approval"
).split()
STATUSES = ["open", "pending", "closed", "archived"]
TAGS = ["urgent", "finance", "legal", "hr", "ops", "vendor"]
OWNERS = ["ana", "bo", "chen", "dev", "eli", "fay", "gus", "hana"]


def documents(seed: int = 7, count: int = 400) -> List[Dict]:
    rng = random.Random(seed)
    docs = []
    for i in range(count):
        docs.append(
            {
                "_id": "case-%04d" % i,
                "title": " ".join(rng.choice(WORDS) for _ in range(rng.randint(2, 5))),
                "body": " ".join(rng.choice(WORDS) for _ in range(rng.randint(8, 30))),
                "status": rng.choice(STATUSES),
                "tags": sorted(rng.sample(TAGS, rng.randint(1, 3))),
                "owner": rng.choice(OWNERS),
                "priority": rng.randint(1, 5),
                "amount": round(rng.uniform(10, 5000), 2),
                "created": "2026-%02d-%02dT%02d:00:00Z" % (rng.randint(1, 12), rng.randint(1, 28), rng.randint(0, 23)),
            }
        )
    return docs


def _req(rid: str, construct: str, op: str, body: Dict, **extra) -> Dict:
    return {"id": rid, "construct": construct, "op": op, "body": body, **extra}


def requests() -> Iterator[Dict]:
    by_id = [{"_id": "asc"}]
    yield _req("search.match", "match", "search", {"query": {"match": {"title": "contract breach"}}, "size": 400})
    yield _req("search.match_and", "match operator and", "search", {"query": {"match": {"body": {"query": "lease renewal", "operator": "and"}}}, "size": 400})
    yield _req("search.match_phrase", "match_phrase", "search", {"query": {"match_phrase": {"body": "payment dispute"}}, "size": 400})
    yield _req("search.multi_match", "multi_match", "search", {"query": {"multi_match": {"query": "audit", "fields": ["title", "body"]}}, "size": 400})
    yield _req("search.top10", "match, top 10 by score", "search", {"query": {"match": {"body": "warranty claim"}}})
    yield _req("search.bool_filter", "bool must + filter + must_not", "search", {"query": {"bool": {"must": [{"match": {"body": "invoice"}}], "filter": [{"term": {"status": "open"}}, {"range": {"priority": {"gte": 3}}}], "must_not": [{"term": {"tags": "hr"}}]}}, "size": 400})
    yield _req("search.should_msm", "bool should minimum_should_match", "search", {"query": {"bool": {"should": [{"term": {"tags": "urgent"}}, {"term": {"tags": "legal"}}, {"term": {"owner": "ana"}}], "minimum_should_match": 2}}, "sort": by_id, "size": 400})
    yield _req("search.terms", "terms", "search", {"query": {"terms": {"owner": ["bo", "chen"]}}, "sort": by_id, "size": 400})
    yield _req("search.range_date", "range on a date", "search", {"query": {"range": {"created": {"gte": "2026-03-01", "lt": "2026-06-01"}}}, "sort": by_id, "size": 400})
    yield _req("search.exists_prefix", "exists, prefix", "search", {"query": {"bool": {"filter": [{"exists": {"field": "tags"}}, {"prefix": {"owner": "h"}}]}}, "sort": by_id, "size": 400})
    yield _req("search.wildcard", "wildcard", "search", {"query": {"wildcard": {"owner": {"value": "*e*"}}}, "sort": by_id, "size": 400})
    yield _req("search.ids", "ids", "search", {"query": {"ids": {"values": ["case-0001", "case-0002", "case-0399"]}}, "sort": by_id})
    yield _req("search.sort_page", "sort + from/size", "search", {"query": {"term": {"status": "pending"}}, "sort": [{"priority": "desc"}, {"amount": "asc"}], "from": 20, "size": 20})
    yield _req("search.search_after", "search_after", "search", {"query": {"match_all": {}}, "sort": [{"amount": "asc"}, {"_id": "asc"}], "size": 25, "search_after": [1000.0, "case-0000"]})
    yield _req("search.source_filter", "_source includes", "search", {"query": {"term": {"owner": "dev"}}, "_source": ["title", "priority"], "sort": by_id, "size": 400})
    yield _req("count.filter", "_count", "count", {"query": {"bool": {"filter": [{"term": {"status": "closed"}}]}}})
    yield _req("aggs.terms", "terms aggregation", "search", {"size": 0, "aggs": {"s": {"terms": {"field": "status"}}}})
    yield _req("aggs.terms_avg", "terms + avg sub-aggregation", "search", {"size": 0, "aggs": {"o": {"terms": {"field": "owner", "size": 3}, "aggs": {"a": {"avg": {"field": "amount"}}}}}})
    yield _req("aggs.date_histogram", "date_histogram", "search", {"size": 0, "aggs": {"m": {"date_histogram": {"field": "created", "calendar_interval": "month"}}}})
    yield _req("aggs.histogram", "histogram", "search", {"size": 0, "aggs": {"h": {"histogram": {"field": "amount", "interval": 1000}}}})
    yield _req("aggs.range", "range aggregation", "search", {"size": 0, "aggs": {"r": {"range": {"field": "priority", "ranges": [{"to": 3}, {"from": 3}]}}}})
    yield _req("aggs.cardinality_stats", "cardinality, stats", "search", {"size": 0, "aggs": {"c": {"cardinality": {"field": "owner"}}, "st": {"stats": {"field": "amount"}}}})
    yield _req("aggs.filter", "filter aggregation", "search", {"size": 0, "query": {"match": {"body": "vendor"}}, "aggs": {"u": {"filter": {"term": {"tags": "urgent"}}, "aggs": {"mx": {"max": {"field": "priority"}}}}}})
    yield _req("scroll.walk", "scroll", "scroll", {"query": {"range": {"priority": {"lte": 2}}}, "size": 25, "sort": by_id}, params={"scroll": "1m"})
    yield _req("write.update_doc", "update with doc", "update", {"doc": {"status": "closed", "priority": 1}}, doc_id="case-0005")
    yield _req("write.update_script", "update with a script", "update", {"script": {"source": "ctx._source.priority += params.d; ctx._source.tags.add('reviewed')", "lang": "painless", "params": {"d": 1}}}, doc_id="case-0006")
    yield _req("write.upsert", "update with upsert", "update", {"doc": {"status": "open"}, "upsert": {"title": "new case", "status": "open", "priority": 2}}, doc_id="case-9000")
    yield _req("write.bulk", "bulk index, update, delete", "bulk", [
        {"index": {"_id": "case-9001"}}, {"title": "bulk notice", "status": "open", "priority": 4, "owner": "ana"},
        {"update": {"_id": "case-0007"}}, {"doc": {"owner": "zed"}},
        {"delete": {"_id": "case-0008"}},
    ])
    yield _req("write.update_by_query", "update_by_query with a script", "update_by_query", {"query": {"term": {"owner": "gus"}}, "script": {"source": "if (ctx._source.priority < 5) { ctx._source.priority++ } else { ctx.op = 'noop' }", "lang": "painless"}})
    yield _req("write.delete_by_query", "delete_by_query", "delete_by_query", {"query": {"bool": {"filter": [{"term": {"status": "archived"}}, {"range": {"amount": {"lt": 500}}}]}}})
    yield _req("search.after_writes", "search after the writes", "search", {"query": {"match_all": {}}, "sort": by_id, "size": 1000})
