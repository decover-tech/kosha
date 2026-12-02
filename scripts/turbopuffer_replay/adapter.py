"""Reference adapter: turbopuffer-shaped calls to Kosha `/v1` requests (#732).

An application that runs on turbopuffer through its own port switches to
Kosha by replacing only the client under that port. This module is the
reference for that client layer: each function maps one turbopuffer
request to the Kosha request that serves it, or the Kosha response back to
the turbopuffer shape the port reads. `replay.py` drives it.

Covered primitives (the milestone 25 surface):

| turbopuffer                                   | Kosha                                          |
|-----------------------------------------------|------------------------------------------------|
| `rank_by: [f, "BM25", q]`                     | `query_text` + `fields: [f]`, operator `or`    |
| `rank_by: ["Sum" / "Max", [...]]`             | `rank_by: {"sum" / "max": [...]}` (#728)       |
| `["Product", [w, clause]]` inside Sum / Max   | the clause with `weight: w`                    |
| a filter inside Sum / Max                     | a constant-score `filter` clause (#728)        |
| `rank_by: [vector, "ANN", v]`                 | `knn`                                          |
| `rank_by: [attr, "asc" / "desc"]`             | `sort`                                         |
| `filters` (Eq, NotEq, In, NotIn, Lt, Lte, Gt, Gte, And, Or, Not) | `term`, `terms`, `range`, `bool` |
| `ContainsAllTokens` / `ContainsAnyToken`      | `contains_tokens` mode all / any (#726)        |
| `ContainsTokenSequence`                       | `contains_token_sequence` (#726)               |
| `aggregate_by: {name: ["Count"]}`             | exact `total_hits`                             |
| ... with `group_by: [attr]`                   | a `terms` aggregation on `attr`                |
| multi-query `{"queries": [...]}`              | `POST .../msearch` (#730)                      |
| `upsert_rows` / `patch_rows`                  | `POST .../documents` / `.../replace`           |
| `upsert_condition` / `patch_condition`        | `condition` (#729)                             |
| `deletes` / `delete_by_filter`                | `POST .../delete`                              |
"""

from __future__ import annotations

from typing import Any

# How many groups a grouped count asks for; a recording with more groups
# than this is reported as a mismatch rather than silently truncated.
MAX_GROUPS = 10_000


MATCH_ALL = {"match_all": {}}


class Unsupported(ValueError):
    """A turbopuffer construct the adapter does not map."""


def _value(v: Any) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    return str(v)


def _tokens(v: Any) -> list[str]:
    if isinstance(v, list):
        return [str(t).lower() for t in v]
    return str(v).lower().split()


COMPARISONS = {"Lt": "lt", "Lte": "lte", "Gt": "gt", "Gte": "gte"}


def filter_clause(f: list) -> dict:
    """A turbopuffer filter expression as a Kosha filter clause."""
    if not isinstance(f, list) or len(f) < 2:
        raise Unsupported(f"filter {f!r}")
    if f[0] in ("And", "Or"):
        children = [filter_clause(c) for c in f[1]]
        if f[0] == "And":
            return {"bool": {"must": children}}
        return {"bool": {"should": children, "minimum_should_match": 1}}
    if f[0] == "Not":
        return {"bool": {"must_not": [filter_clause(f[1])]}}
    field, op, operand = f[0], f[1], f[2] if len(f) > 2 else None
    if op == "Eq":
        return {"term": {field: _value(operand)}}
    if op == "NotEq":
        return {"bool": {"must_not": [{"term": {field: _value(operand)}}]}}
    if op == "In":
        return {"terms": {field: [_value(v) for v in operand]}}
    if op == "NotIn":
        return {"bool": {"must_not": [{"terms": {field: [_value(v) for v in operand]}}]}}
    if op in COMPARISONS:
        return {"range": {field: {COMPARISONS[op]: _value(operand)}}}
    if op in ("ContainsAllTokens", "ContainsAnyToken"):
        mode = "all" if op == "ContainsAllTokens" else "any"
        return {"contains_tokens": {"field": field, "tokens": _tokens(operand), "mode": mode}}
    if op == "ContainsTokenSequence":
        return {"contains_token_sequence": {"field": field, "tokens": _tokens(operand)}}
    raise Unsupported(f"filter operator {op!r}")


def _rank_clause(c: list, weight: float = 1.0) -> dict:
    if c and c[0] == "Product":
        w, inner = c[1]
        if isinstance(inner, (int, float)):
            w, inner = inner, w
        return _rank_clause(inner, weight * float(w))
    if len(c) == 3 and c[1] == "BM25":
        clause: dict = {"bm25": {"field": c[0], "query": c[2]}}
    else:
        clause = {"filter": filter_clause(c)}
    if weight != 1.0:
        clause["weight"] = weight
    return clause


def primitive(query: dict) -> str:
    """The replay report's primitive for a turbopuffer query."""
    if "aggregate_by" in query:
        return "group_count" if query.get("group_by") else "count"
    rank_by = query.get("rank_by") or []
    if rank_by and rank_by[0] in ("Sum", "Max"):
        return "composite_rank"
    if len(rank_by) == 3 and rank_by[1] == "BM25":
        if query.get("filters") and _has_token_filter(query["filters"]):
            return "token_filter"
        return "bm25"
    if len(rank_by) == 3 and rank_by[1] == "ANN":
        return "knn"
    if query.get("filters") and _has_token_filter(query["filters"]):
        return "token_filter"
    return "filter_order"


def _has_token_filter(f: Any) -> bool:
    if not isinstance(f, list):
        return False
    if len(f) > 1 and f[1] in ("ContainsAllTokens", "ContainsAnyToken", "ContainsTokenSequence"):
        return True
    return any(_has_token_filter(c) for c in f if isinstance(c, list))


def search_body(query: dict) -> dict:
    """A turbopuffer query as a Kosha `/v1/namespaces/{ns}/search` body."""
    top_k = int(query.get("top_k", 10))
    body: dict = {"query_text": "", "max_results": top_k, "exact_total_hits": True}
    filt = filter_clause(query["filters"]) if query.get("filters") else None
    if "aggregate_by" in query:
        aggs = query["aggregate_by"]
        if any(spec != ["Count"] for spec in aggs.values()):
            raise Unsupported(f"aggregate_by {aggs!r}")
        group_by = query.get("group_by") or []
        if len(group_by) > 1:
            raise Unsupported("group_by on more than one attribute")
        body["max_results"] = 0
        if group_by:
            body["aggs"] = {"groups": {"terms": {"field": group_by[0], "size": MAX_GROUPS}}}
        body["filter"] = filt or MATCH_ALL
        return body
    rank_by = query.get("rank_by")
    if not rank_by:
        raise Unsupported("a query with neither rank_by nor aggregate_by")
    if rank_by[0] in ("Sum", "Max"):
        key = rank_by[0].lower()
        body["rank_by"] = {key: [_rank_clause(c) for c in rank_by[1]]}
    elif len(rank_by) == 3 and rank_by[1] == "BM25":
        body["query_text"] = rank_by[2]
        body["fields"] = [rank_by[0]]
        body["operator"] = "or"
    elif len(rank_by) == 3 and rank_by[1] == "ANN":
        knn: dict = {"field": rank_by[0], "vector": rank_by[2], "k": top_k}
        if filt:
            knn["filter"] = filt
            filt = None
        knn["num_candidates"] = max(100, 10 * top_k)
        body["knn"] = knn
    elif len(rank_by) == 2 and rank_by[1] in ("asc", "desc"):
        attr = "_id" if rank_by[0] == "id" else rank_by[0]
        body["sort"] = [{attr: {"order": rank_by[1]}}]
        if attr != "_id":
            body["sort"].append({"_id": {"order": "asc"}})
        filt = filt or MATCH_ALL
    else:
        raise Unsupported(f"rank_by {rank_by!r}")
    if filt:
        body["filter"] = filt
    return body


def document(row: dict, schema: dict) -> dict:
    """A turbopuffer row as a Kosha document; `schema` maps attribute to
    Kosha field type (`Text`, `Keyword`, `Integer`, `Float`, `Vector`, ...)."""
    # turbopuffer filters and deletes address rows by `id`; Kosha's document
    # id is not a filterable field, so the id is also stored as a keyword.
    fields = [] if "id" in schema else [{"name": "id", "field_type": "Keyword", "value": str(row["id"])}]
    for name, value in row.items():
        if name == "id" or value is None:
            continue
        if name not in schema:
            raise Unsupported(f"attribute {name!r} is not in the schema")
        kind = schema[name]
        if kind == "Vector":
            text = "[" + ",".join(repr(float(x)) for x in value) + "]"
        else:
            text = _value(value)
        fields.append({"name": name, "field_type": kind, "value": text})
    return {"id": str(row["id"]), "fields": fields}


def condition(cond: list | None) -> dict | None:
    """A turbopuffer `upsert_condition` / `patch_condition` as a Kosha
    write condition: `[attr, "Lt", ["$ref_new", attr]]` or `["id", "Eq", null]`."""
    if cond is None:
        return None
    if len(cond) == 3 and cond[1] == "Eq" and cond[2] is None:
        return {"not_exists": True}
    if (
        len(cond) == 3
        and cond[1] in ("Lt", "Lte", "Eq")
        and isinstance(cond[2], list)
        and cond[2] == ["$ref_new", cond[0]]
    ):
        return {"field": cond[0], "op": cond[1].lower(), "ref": "new"}
    raise Unsupported(f"condition {cond!r}")


def write_requests(write: dict, schema: dict) -> list[tuple[str, dict]]:
    """A turbopuffer write as `(path suffix, Kosha body)` requests, in order."""
    out: list[tuple[str, dict]] = []
    if write.get("upsert_rows"):
        body: dict = {"documents": [document(r, schema) for r in write["upsert_rows"]]}
        if write.get("upsert_condition") is not None:
            body["condition"] = condition(write["upsert_condition"])
        out.append(("documents", body))
    if write.get("patch_rows"):
        body = {"documents": [document(r, schema) for r in write["patch_rows"]]}
        if write.get("patch_condition") is not None:
            body["condition"] = condition(write["patch_condition"])
        out.append(("replace", body))
    if write.get("deletes"):
        ids = [str(i) for i in write["deletes"]]
        out.append(("delete", {"filter": {"terms": {"id": ids}}}))
    if write.get("delete_by_filter"):
        out.append(("delete", {"filter": filter_clause(write["delete_by_filter"])}))
    return out


def query_response(query: dict, kosha: dict) -> dict:
    """A Kosha search response in the turbopuffer shape the port reads."""
    if "aggregate_by" in query:
        name = next(iter(query["aggregate_by"]))
        if query.get("group_by"):
            attr = query["group_by"][0]
            buckets = ((kosha.get("aggregations") or {}).get("groups") or {}).get("buckets", [])
            return {
                "aggregation_groups": [
                    {attr: b["key"], name: b["doc_count"]} for b in buckets
                ]
            }
        return {"aggregations": {name: kosha.get("total_hits", 0)}}
    return {
        "rows": [
            {"id": r["doc_id"], "$score": r.get("score")} for r in kosha.get("results", [])
        ]
    }
