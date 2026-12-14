"""Supported Turbopuffer drop-in client adapter for Kosha `/v1` (#964).

Graduated from ``scripts/turbopuffer_replay/adapter.py`` into a tested,
supported SDK module so applications built against Turbopuffer can switch to
Kosha by swapping only the client layer.

Covered surface:

- Writes: ``upsert_rows``, ``upsert_columns``, ``patch_rows``,
  ``patch_columns``, ``upsert_condition``, ``patch_condition``, ``deletes``,
  ``delete_by_filter``.
- Queries: ``rank_by`` (BM25, composite ``Sum`` / ``Max`` / ``Product`` with
  weights and filter clauses, ``ANN`` kNN, attribute ``asc`` / ``desc`` sort),
  ``filters`` (``Eq``, ``NotEq``, ``In``, ``NotIn``, ``Lt``, ``Lte``, ``Gt``,
  ``Gte``, ``And``, ``Or``, ``Not``, ``ContainsAllTokens``,
  ``ContainsAnyToken``, ``ContainsTokenSequence``), ``aggregate_by``
  (``Count``), ``group_by``, ``include_attributes``, ``top_k``.
- Multi-query: ``multi_query`` -> ``POST /v1/namespaces/{ns}/msearch``.
- Cache warming: ``hint_cache_warm`` -> ``POST /v1/namespaces/{ns}/hint_cache_warm``.

Any unmapped construct fails fast with :class:`Unsupported`.
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable

# How many groups a grouped count asks for; a recording with more groups
# than this is reported as a mismatch rather than silently truncated.
MAX_GROUPS = 10_000

MATCH_ALL = {"match_all": {}}

COMPARISONS = {"Lt": "lt", "Lte": "lte", "Gt": "gt", "Gte": "gte"}

_SUPPORTED_WRITE_KEYS = frozenset(
    {
        "upsert_rows",
        "upsert_columns",
        "upsert_condition",
        "patch_rows",
        "patch_columns",
        "patch_condition",
        "deletes",
        "delete_by_filter",
        "distance_metric",
        "schema",
    }
)

_SUPPORTED_QUERY_KEYS = frozenset(
    {
        "rank_by",
        "filters",
        "top_k",
        "aggregate_by",
        "group_by",
        "include_attributes",
        "include_vectors",
    }
)


class Unsupported(ValueError):
    """A Turbopuffer construct the Kosha adapter does not map."""


def _value(v: Any) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    return str(v)


def _tokens(v: Any) -> list[str]:
    if isinstance(v, list):
        return [str(t).lower() for t in v]
    return str(v).lower().split()


def _infer_field_type(v: Any) -> str:
    if isinstance(v, bool):
        return "Boolean"
    if isinstance(v, int):
        return "Integer"
    if isinstance(v, float):
        return "Float"
    if isinstance(v, list) and v and all(isinstance(x, (int, float)) and not isinstance(x, bool) for x in v):
        return "Vector"
    return "Text"


def _decode_field_value(field_type: str | None, raw: Any) -> Any:
    if not isinstance(raw, str):
        return raw
    ft = (field_type or "").lower()
    if ft in ("integer", "field_type_integer"):
        try:
            return int(raw)
        except ValueError:
            return raw
    if ft in ("float", "field_type_float"):
        try:
            return float(raw)
        except ValueError:
            return raw
    if ft in ("boolean", "field_type_boolean"):
        if raw.lower() == "true":
            return True
        if raw.lower() == "false":
            return False
        return raw
    if ft in ("vector", "field_type_vector"):
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, list):
                return parsed
        except ValueError:
            pass
    return raw


def filter_clause(f: list[Any]) -> dict[str, Any]:
    """Translate a Turbopuffer filter expression into a Kosha filter clause."""
    if not isinstance(f, list) or len(f) < 2:
        raise Unsupported(f"filter {f!r}")
    if f[0] in ("And", "Or"):
        if not isinstance(f[1], list):
            raise Unsupported(f"filter {f!r}")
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
        if not isinstance(operand, list):
            raise Unsupported(f"In filter operand must be a list, got {operand!r}")
        return {"terms": {field: [_value(v) for v in operand]}}
    if op == "NotIn":
        if not isinstance(operand, list):
            raise Unsupported(f"NotIn filter operand must be a list, got {operand!r}")
        return {"bool": {"must_not": [{"terms": {field: [_value(v) for v in operand]}}]}}
    if op in COMPARISONS:
        return {"range": {field: {COMPARISONS[op]: _value(operand)}}}
    if op in ("ContainsAllTokens", "ContainsAnyToken"):
        mode = "all" if op == "ContainsAllTokens" else "any"
        return {"contains_tokens": {"field": field, "tokens": _tokens(operand), "mode": mode}}
    if op == "ContainsTokenSequence":
        return {"contains_token_sequence": {"field": field, "tokens": _tokens(operand)}}
    raise Unsupported(f"filter operator {op!r}")


def _rank_clause(c: list[Any], weight: float = 1.0) -> dict[str, Any]:
    if not isinstance(c, list) or not c:
        raise Unsupported(f"rank clause {c!r}")
    if c[0] == "Product":
        if len(c) != 2 or not isinstance(c[1], list) or len(c[1]) != 2:
            raise Unsupported(f"Product clause {c!r}")
        w, inner = c[1]
        if isinstance(inner, (int, float)):
            w, inner = inner, w
        if not isinstance(w, (int, float)):
            raise Unsupported(f"Product weight must be numeric, got {w!r}")
        return _rank_clause(inner, weight * float(w))
    if len(c) == 3 and c[1] == "BM25":
        clause: dict[str, Any] = {"bm25": {"field": c[0], "query": c[2]}}
    else:
        clause = {"filter": filter_clause(c)}
    if weight != 1.0:
        clause["weight"] = weight
    return clause


def _has_token_filter(f: Any) -> bool:
    if not isinstance(f, list):
        return False
    if len(f) > 1 and f[1] in ("ContainsAllTokens", "ContainsAnyToken", "ContainsTokenSequence"):
        return True
    return any(_has_token_filter(c) for c in f if isinstance(c, list))


def primitive(query: dict[str, Any]) -> str:
    """Classify a Turbopuffer query by its replay primitive name."""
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


def columns_to_rows(columns: dict[str, list[Any]]) -> list[dict[str, Any]]:
    """Transpose Turbopuffer ``upsert_columns`` / ``patch_columns`` into rows."""
    if not isinstance(columns, dict):
        raise Unsupported(f"columns payload must be a dict, got {type(columns).__name__}")
    if not columns:
        return []
    if "id" not in columns:
        raise Unsupported("columns payload must include an 'id' column")
    id_col = columns["id"]
    if not isinstance(id_col, list):
        raise Unsupported("columns['id'] must be a list")
    n = len(id_col)
    for name, values in columns.items():
        if not isinstance(values, list):
            raise Unsupported(f"column {name!r} must be a list")
        if len(values) != n:
            raise Unsupported(
                f"column {name!r} length {len(values)} does not match 'id' column length {n}"
            )
    rows: list[dict[str, Any]] = []
    for i in range(n):
        row: dict[str, Any] = {}
        for name, values in columns.items():
            val = values[i]
            if val is not None or name == "id":
                row[name] = val
        rows.append(row)
    return rows


def search_body(query: dict[str, Any]) -> dict[str, Any]:
    """Translate a Turbopuffer query dict into a Kosha `/v1/namespaces/{ns}/search` body."""
    if not isinstance(query, dict):
        raise Unsupported(f"query must be a dict, got {type(query).__name__}")
    unknown = set(query) - _SUPPORTED_QUERY_KEYS
    if unknown:
        raise Unsupported(f"unsupported query parameter(s): {sorted(unknown)}")

    inc = query.get("include_attributes")
    if inc is not None and not isinstance(inc, (bool, list)):
        raise Unsupported(f"include_attributes must be bool or list[str], got {inc!r}")
    if isinstance(inc, list) and not all(isinstance(a, str) for a in inc):
        raise Unsupported(f"include_attributes entries must be strings, got {inc!r}")

    top_k = int(query.get("top_k", 10))
    body: dict[str, Any] = {"query_text": "", "max_results": top_k, "exact_total_hits": True}
    filt = filter_clause(query["filters"]) if query.get("filters") is not None else None

    if "aggregate_by" in query and query["aggregate_by"] is not None:
        aggs = query["aggregate_by"]
        if not isinstance(aggs, dict) or not aggs:
            raise Unsupported(f"aggregate_by {aggs!r}")
        if any(spec != ["Count"] for spec in aggs.values()):
            raise Unsupported(f"aggregate_by {aggs!r}")
        group_by = query.get("group_by") or []
        if not isinstance(group_by, list) or len(group_by) > 1:
            raise Unsupported("group_by on more than one attribute")
        body["max_results"] = 0
        if group_by:
            body["aggs"] = {"groups": {"terms": {"field": group_by[0], "size": MAX_GROUPS}}}
        body["filter"] = filt or MATCH_ALL
        return body

    rank_by = query.get("rank_by")
    if not rank_by or not isinstance(rank_by, list):
        raise Unsupported("a query with neither rank_by nor aggregate_by")
    if rank_by[0] in ("Sum", "Max"):
        if len(rank_by) != 2 or not isinstance(rank_by[1], list):
            raise Unsupported(f"rank_by {rank_by!r}")
        key = rank_by[0].lower()
        body["rank_by"] = {key: [_rank_clause(c) for c in rank_by[1]]}
    elif len(rank_by) == 3 and rank_by[1] == "BM25":
        body["query_text"] = rank_by[2]
        body["fields"] = [rank_by[0]]
        body["operator"] = "or"
    elif len(rank_by) == 3 and rank_by[1] == "ANN":
        knn: dict[str, Any] = {"field": rank_by[0], "vector": rank_by[2], "k": top_k}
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


def document(row: dict[str, Any], schema: dict[str, str] | None = None) -> dict[str, Any]:
    """Translate a Turbopuffer row into a Kosha document.

    When ``schema`` is given, it maps each attribute name to a Kosha field type
    (``Text``, ``Keyword``, ``Integer``, ``Float``, ``Date``, ``Boolean``,
    ``Vector``, ``Uuid``) and unknown attributes raise :class:`Unsupported`.
    """
    if "id" not in row:
        raise Unsupported("row is missing required 'id' attribute")
    has_id_in_schema = schema is not None and "id" in schema
    fields: list[dict[str, Any]] = (
        []
        if has_id_in_schema
        else [{"name": "id", "field_type": "Keyword", "value": str(row["id"])}]
    )
    for name, value in row.items():
        if name == "id" or value is None:
            continue
        if schema is not None:
            if name not in schema:
                raise Unsupported(f"attribute {name!r} is not in the schema")
            kind = schema[name]
        else:
            kind = _infer_field_type(value)
        if kind == "Vector":
            text = "[" + ",".join(repr(float(x)) for x in value) + "]"
        else:
            text = _value(value)
        fields.append({"name": name, "field_type": kind, "value": text})
    return {"id": str(row["id"]), "fields": fields}


def condition(cond: list[Any] | None) -> dict[str, Any] | None:
    """Translate a Turbopuffer ``upsert_condition`` / ``patch_condition`` into a
    Kosha write condition.
    """
    if cond is None:
        return None
    if not isinstance(cond, list):
        raise Unsupported(f"condition {cond!r}")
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


def write_requests(
    write: dict[str, Any], schema: dict[str, str] | None = None
) -> list[tuple[str, dict[str, Any]]]:
    """Translate a Turbopuffer write request into ordered ``(path_suffix, body)``
    Kosha `/v1/namespaces/{ns}/...` requests.
    """
    if not isinstance(write, dict):
        raise Unsupported(f"write payload must be a dict, got {type(write).__name__}")
    unknown = set(write) - _SUPPORTED_WRITE_KEYS
    if unknown:
        raise Unsupported(f"unsupported write parameter(s): {sorted(unknown)}")

    metric = write.get("distance_metric")
    if metric is not None and metric not in ("cosine_distance", "cosine"):
        raise Unsupported(f"distance_metric {metric!r} is not supported by Kosha (use cosine_distance)")

    out: list[tuple[str, dict[str, Any]]] = []

    upsert_rows: list[dict[str, Any]] = []
    if write.get("upsert_rows"):
        upsert_rows.extend(write["upsert_rows"])
    if write.get("upsert_columns"):
        upsert_rows.extend(columns_to_rows(write["upsert_columns"]))
    if upsert_rows:
        body: dict[str, Any] = {"documents": [document(r, schema) for r in upsert_rows]}
        if write.get("upsert_condition") is not None:
            body["condition"] = condition(write["upsert_condition"])
        out.append(("documents", body))

    patch_rows: list[dict[str, Any]] = []
    if write.get("patch_rows"):
        patch_rows.extend(write["patch_rows"])
    if write.get("patch_columns"):
        patch_rows.extend(columns_to_rows(write["patch_columns"]))
    if patch_rows:
        body = {"documents": [document(r, schema) for r in patch_rows]}
        if write.get("patch_condition") is not None:
            body["condition"] = condition(write["patch_condition"])
        out.append(("replace", body))

    if write.get("deletes"):
        ids = [str(i) for i in write["deletes"]]
        out.append(("delete", {"filter": {"terms": {"id": ids}}}))
    if write.get("delete_by_filter") is not None:
        out.append(("delete", {"filter": filter_clause(write["delete_by_filter"])}))
    return out


def query_response(query: dict[str, Any], kosha: dict[str, Any]) -> dict[str, Any]:
    """Translate a Kosha search response back into the Turbopuffer shape."""
    if "aggregate_by" in query and query["aggregate_by"] is not None:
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

    inc = query.get("include_attributes")
    include_vectors = bool(query.get("include_vectors", False))
    rows: list[dict[str, Any]] = []
    for r in kosha.get("results", []):
        row: dict[str, Any] = {"id": r["doc_id"], "$score": r.get("score")}
        if inc or include_vectors:
            allowed: set[str] | None = set(inc) if isinstance(inc, list) else None
            for f in r.get("fields") or []:
                fname = f.get("name")
                if not fname or fname == "id":
                    continue
                ft = f.get("field_type")
                is_vec = (ft or "").lower() in ("vector", "field_type_vector")
                if is_vec:
                    if not include_vectors and (allowed is None or fname not in allowed):
                        continue
                else:
                    if not inc:
                        continue
                    if allowed is not None and fname not in allowed:
                        continue
                val = _decode_field_value(ft, f.get("value"))
                if fname in row:
                    existing = row[fname]
                    if isinstance(existing, list):
                        existing.append(val)
                    else:
                        row[fname] = [existing, val]
                else:
                    row[fname] = val
        rows.append(row)
    return {"rows": rows}


# ── High-level drop-in client ────────────────────────────────────────────────

TransportFn = Callable[[str, str, dict[str, Any] | None], tuple[int, Any]]


class TurbopufferError(RuntimeError):
    """HTTP error returned by Kosha while serving a Turbopuffer-compatible call."""

    def __init__(self, status: int, message: str, body: Any = None) -> None:
        super().__init__(f"HTTP {status}: {message}")
        self.status = status
        self.body = body


class _StdlibTransport:
    def __init__(self, base_url: str, api_key: str | None = None, timeout: float = 30.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.timeout = timeout

    def __call__(self, method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers = {"accept": "application/json"}
        if data is not None:
            headers["content-type"] = "application/json"
        if self.api_key:
            headers["authorization"] = f"Bearer {self.api_key}"
        req = urllib.request.Request(
            self.base_url + path,
            data=data,
            headers=headers,
            method=method.upper(),
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read()
                return resp.status, json.loads(raw) if raw else {}
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            try:
                parsed = json.loads(raw)
            except ValueError:
                parsed = raw.decode("utf-8", errors="replace")
            return exc.code, parsed


class TurbopufferNamespace:
    """Drop-in Turbopuffer namespace handle backed by Kosha `/v1`."""

    def __init__(
        self,
        name: str,
        transport: TransportFn,
        schema: dict[str, str] | None = None,
    ) -> None:
        if not name:
            raise ValueError("namespace name must not be empty")
        self.name = name
        self._transport = transport
        self._schema = dict(schema) if schema is not None else None

    def _path(self, suffix: str) -> str:
        encoded = urllib.parse.quote(self.name, safe="")
        return f"/v1/namespaces/{encoded}/{suffix}" if suffix else f"/v1/namespaces/{encoded}"

    def _call(self, method: str, path: str, body: dict[str, Any] | None = None) -> Any:
        status, resp = self._transport(method, path, body)
        if not (200 <= status < 300):
            msg = resp.get("error", str(resp)) if isinstance(resp, dict) else str(resp)
            raise TurbopufferError(status, msg, resp)
        return resp

    def write(
        self,
        *,
        upsert_rows: list[dict[str, Any]] | None = None,
        upsert_columns: dict[str, list[Any]] | None = None,
        upsert_condition: list[Any] | None = None,
        patch_rows: list[dict[str, Any]] | None = None,
        patch_columns: dict[str, list[Any]] | None = None,
        patch_condition: list[Any] | None = None,
        deletes: list[Any] | None = None,
        delete_by_filter: list[Any] | None = None,
        distance_metric: str | None = None,
        schema: dict[str, str] | None = None,
        **extra: Any,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = dict(extra)
        if upsert_rows is not None:
            payload["upsert_rows"] = upsert_rows
        if upsert_columns is not None:
            payload["upsert_columns"] = upsert_columns
        if upsert_condition is not None:
            payload["upsert_condition"] = upsert_condition
        if patch_rows is not None:
            payload["patch_rows"] = patch_rows
        if patch_columns is not None:
            payload["patch_columns"] = patch_columns
        if patch_condition is not None:
            payload["patch_condition"] = patch_condition
        if deletes is not None:
            payload["deletes"] = deletes
        if delete_by_filter is not None:
            payload["delete_by_filter"] = delete_by_filter
        if distance_metric is not None:
            payload["distance_metric"] = distance_metric

        effective_schema = schema if schema is not None else self._schema
        reqs = write_requests(payload, effective_schema)
        rows_affected = 0
        statuses: list[str] | None = None
        for suffix, body in reqs:
            resp = self._call("POST", self._path(suffix), body)
            if isinstance(resp, dict):
                if "indexed_count" in resp:
                    rows_affected += int(resp["indexed_count"])
                elif "deleted_count" in resp:
                    rows_affected += int(resp["deleted_count"])
                if "condition" in body and "results" in resp:
                    statuses = [r.get("status", "applied") for r in resp["results"]]
        result: dict[str, Any] = {"rows_affected": rows_affected}
        if statuses is not None:
            result["statuses"] = statuses
        return result

    def query(
        self,
        *,
        rank_by: list[Any] | None = None,
        filters: list[Any] | None = None,
        top_k: int = 10,
        aggregate_by: dict[str, Any] | None = None,
        group_by: list[str] | None = None,
        include_attributes: bool | list[str] | None = None,
        include_vectors: bool | None = None,
        **extra: Any,
    ) -> dict[str, Any]:
        q: dict[str, Any] = dict(extra)
        q["top_k"] = top_k
        if rank_by is not None:
            q["rank_by"] = rank_by
        if filters is not None:
            q["filters"] = filters
        if aggregate_by is not None:
            q["aggregate_by"] = aggregate_by
        if group_by is not None:
            q["group_by"] = group_by
        if include_attributes is not None:
            q["include_attributes"] = include_attributes
        if include_vectors is not None:
            q["include_vectors"] = include_vectors
        body = search_body(q)
        resp = self._call("POST", self._path("search"), body)
        return query_response(q, resp)

    def multi_query(self, queries: list[dict[str, Any]]) -> dict[str, Any]:
        if not isinstance(queries, list):
            raise Unsupported("multi_query expects a list of query dicts")
        bodies = [search_body(q) for q in queries]
        resp = self._call("POST", self._path("msearch"), {"queries": bodies})
        items = resp.get("responses", []) if isinstance(resp, dict) else []
        if len(items) != len(queries):
            raise TurbopufferError(
                502,
                f"msearch returned {len(items)} responses for {len(queries)} queries",
                resp,
            )
        results: list[dict[str, Any]] = []
        for q, item in zip(queries, items):
            item_status = int(item.get("status", 200))
            if not (200 <= item_status < 300):
                raise TurbopufferError(item_status, str(item.get("error", item)), item)
            results.append(query_response(q, item.get("result") or {}))
        return {"results": results}

    def hint_cache_warm(self) -> dict[str, Any]:
        return self._call("POST", self._path("hint_cache_warm"), {})

    def flush(self) -> dict[str, Any]:
        return self._call("POST", self._path("flush"), {})

    def delete_all(self) -> dict[str, Any]:
        return self._call("DELETE", self._path(""), None)


class TurbopufferClient:
    """Drop-in Turbopuffer client backed by Kosha `/v1`.

    Usage::

        from kosha_client.compat.turbopuffer import TurbopufferClient

        tpuf = TurbopufferClient(host="https://kosha.example.com", api_key="sk-...")
        ns = tpuf.namespace("docs", schema={"title": "Text", "vector": "Vector"})
        ns.write(upsert_rows=[{"id": "1", "title": "Hello", "vector": [0.1, 0.2]}])
        res = ns.query(rank_by=["title", "BM25", "hello"], top_k=5)
    """

    def __init__(
        self,
        host: str | None = None,
        api_key: str | None = None,
        *,
        timeout: float = 30.0,
        transport: TransportFn | None = None,
    ) -> None:
        if transport is not None:
            self._transport = transport
        else:
            resolved_host = host or os.environ.get("KOSHA_HOST", "http://localhost:8080")
            resolved_key = api_key if api_key is not None else os.environ.get("KOSHA_API_KEY")
            self._transport = _StdlibTransport(resolved_host, resolved_key, timeout=timeout)

    def namespace(
        self, name: str, *, schema: dict[str, str] | None = None
    ) -> TurbopufferNamespace:
        return TurbopufferNamespace(name, self._transport, schema=schema)

    def namespaces(self, *, prefix: str | None = None) -> dict[str, Any]:
        status, resp = self._transport("GET", "/v1/namespaces", None)
        if not (200 <= status < 300):
            msg = resp.get("error", str(resp)) if isinstance(resp, dict) else str(resp)
            raise TurbopufferError(status, msg, resp)
        items = resp.get("namespaces", []) if isinstance(resp, dict) else []
        out = []
        for item in items:
            ns_id = item.get("name") or item.get("id") if isinstance(item, dict) else str(item)
            if prefix and not ns_id.startswith(prefix):
                continue
            out.append({"id": ns_id})
        return {"namespaces": out}


__all__ = [
    "COMPARISONS",
    "MATCH_ALL",
    "MAX_GROUPS",
    "TurbopufferClient",
    "TurbopufferError",
    "TurbopufferNamespace",
    "Unsupported",
    "columns_to_rows",
    "condition",
    "document",
    "filter_clause",
    "primitive",
    "query_response",
    "search_body",
    "write_requests",
]
