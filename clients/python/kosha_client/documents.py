"""Ordinary documents <-> the /v1 wire (clients/SDK.md, issues #591/#592).

An ordinary document is a dict with a string ``id`` and plain values. The
mapping here is the one the TypeScript and Go SDKs implement; the shared
fixtures in ``clients/conformance/fixtures/documents.json`` pin it.
"""

from __future__ import annotations

import json
import math
from datetime import date, datetime
from typing import Any, Mapping

from .native import KoshaConfigError

# Explicit per-field types: the override for values whose wire type the
# value alone does not decide (a keyword string, a date string, an integer).
FIELD_TYPES = {
    "text": "Text",
    "keyword": "Keyword",
    "integer": "Integer",
    "float": "Float",
    "date": "Date",
    "boolean": "Boolean",
    "vector": "Vector",
    "geo_point": "GeoPoint",
}

# Below this length a numeric list is a tuple (a keyword list), not an
# embedding; the same threshold as the compatibility client.
MIN_VECTOR_DIM = 8

DIAGNOSTIC_KEYS = (
    "consistency_fallback",
    "exhaustive_search_count",
    "knn_degraded_segments",
    "knn_filtered_candidates",
    "knn_mode",
    "prefix_expansions_truncated",
    "rerank_degraded",
    "rerank_degraded_reason",
    "timings",
)


def normalize_types(types: Mapping[str, str] | None) -> dict[str, str]:
    """``{"field": "keyword"}`` -> ``{"field": "Keyword"}``; unknown names fail."""
    out: dict[str, str] = {}
    for name, kind in (types or {}).items():
        wire = FIELD_TYPES.get(str(kind).lower().replace("-", "_"))
        if wire is None and kind in FIELD_TYPES.values():
            wire = kind
        if wire is None:
            raise KoshaConfigError(
                f"field {name!r}: unknown type {kind!r} (one of {', '.join(FIELD_TYPES)})"
            )
        out[name] = wire
    return out


def _is_number(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _number_text(name: str, v: Any) -> str:
    """Shortest round-trip text; an integral float is written without ``.0``
    so the three SDKs encode a number identically."""
    if isinstance(v, float):
        if not math.isfinite(v):
            raise KoshaConfigError(f"field {name!r}: {v!r} is not a finite number")
        if v.is_integer() and abs(v) < 1e21:
            return str(int(v))
        return repr(v)
    return str(v)


def _vector_text(name: str, values: Any) -> str:
    return "[" + ",".join(_number_text(name, float(x)) for x in values) + "]"


def _json(name: str, v: Any) -> str:
    try:
        return json.dumps(v, separators=(",", ":"), ensure_ascii=False, allow_nan=False, default=_json_default)
    except (TypeError, ValueError) as e:
        raise KoshaConfigError(f"field {name!r}: {e}") from None


def _json_default(v: Any) -> Any:
    if isinstance(v, (datetime, date)):
        return v.isoformat()
    raise TypeError(f"unsupported value {v!r} ({type(v).__name__})")


def _check_name(name: Any) -> str:
    if not isinstance(name, str) or not name:
        raise KoshaConfigError(f"field names must be non-empty strings, got {name!r}")
    return name


def doc_id(document: Any) -> str:
    if not isinstance(document, Mapping):
        raise KoshaConfigError(f"a document must be a dict, got {type(document).__name__}")
    value = document.get("id")
    if isinstance(value, bool) or not isinstance(value, (str, int)) or value == "":
        raise KoshaConfigError(f"every document needs a non-empty string or integer 'id', got {value!r}")
    return str(value)


def encode_value(name: str, value: Any, declared: str | None = None) -> dict:
    """One ordinary value as a wire field, or KoshaConfigError."""
    if declared is not None:
        return {"name": name, "field_type": declared, "value": _encode_declared(name, value, declared)}
    if isinstance(value, bool):
        kind, text = "Boolean", "true" if value else "false"
    elif _is_number(value):
        kind, text = "Float", _number_text(name, value)
    elif isinstance(value, str):
        kind, text = "Text", value
    elif isinstance(value, (datetime, date)):
        kind, text = "Date", value.isoformat()
    elif isinstance(value, (list, tuple)):
        items = list(value)
        if len(items) >= MIN_VECTOR_DIM and all(_is_number(x) for x in items):
            kind, text = "Vector", _vector_text(name, items)
        else:
            kind, text = "Keyword", _json(name, items)
    elif isinstance(value, Mapping):
        kind, text = "Keyword", _json(name, dict(value))
    else:
        raise KoshaConfigError(
            f"field {name!r}: unsupported value of type {type(value).__name__}; use a string, "
            "number, boolean, date, list or dict, or declare the field's type"
        )
    return {"name": name, "field_type": kind, "value": text}


def _encode_declared(name: str, value: Any, kind: str) -> str:
    if kind in ("Text", "Keyword"):
        if isinstance(value, str):
            return value
        if kind == "Keyword" and isinstance(value, (list, tuple, Mapping)):
            return _json(name, list(value) if isinstance(value, (list, tuple)) else dict(value))
    elif kind == "Integer":
        if isinstance(value, int) and not isinstance(value, bool):
            return str(value)
        if isinstance(value, float) and value.is_integer():
            return str(int(value))
    elif kind == "Float":
        if _is_number(value):
            return _number_text(name, value)
    elif kind == "Boolean":
        if isinstance(value, bool):
            return "true" if value else "false"
    elif kind == "Date":
        if isinstance(value, (datetime, date)):
            return value.isoformat()
        if isinstance(value, str) and value:
            return value
    elif kind == "Vector":
        if isinstance(value, (list, tuple)) and value and all(_is_number(x) for x in value):
            return _vector_text(name, value)
        if isinstance(value, (list, tuple)) and value and all(
            isinstance(t, (list, tuple)) and t and all(_is_number(x) for x in t) for t in value
        ):
            return "[" + ",".join(_vector_text(name, t) for t in value) + "]"
    elif kind == "GeoPoint":
        if isinstance(value, str) and value:
            return value
        if isinstance(value, Mapping) and _is_number(value.get("lat")) and _is_number(value.get("lon")):
            return _json(name, {"lat": value["lat"], "lon": value["lon"]})
        if isinstance(value, (list, tuple)) and len(value) == 2 and all(_is_number(x) for x in value):
            return _json(name, list(value))
    raise KoshaConfigError(f"field {name!r} is declared {kind} but the value is {value!r}")


def encode_document(document: Any, types: Mapping[str, str] | None = None, *, partial: bool = False) -> dict:
    """An ordinary document as a wire document ``{"id", "fields"}``.

    ``None`` values are left out of a full write (the field is absent after
    the replace); a partial write (merge) rejects them, because a merge
    cannot remove a field.
    """
    ident = doc_id(document)
    fields = []
    for name, value in document.items():
        if name == "id":
            continue
        _check_name(name)
        if value is None:
            if partial:
                raise KoshaConfigError(
                    f"document {ident!r}: update() cannot remove field {name!r}; upsert the whole document instead"
                )
            continue
        fields.append(encode_value(name, value, (types or {}).get(name)))
    # The id is also stored as a keyword field so filters, delete(ids) and
    # get() can select it (filters cannot match the document key itself).
    fields.append({"name": "id", "field_type": "Keyword", "value": ident})
    return {"id": ident, "fields": fields}


def decode_value(value: Any, kind: str | None) -> Any:
    """A wire value back to the ordinary value (the inverse of encode_value)."""
    if not isinstance(value, str):
        return value
    if kind == "Integer":
        try:
            return int(value)
        except ValueError:
            return value
    if kind == "Float":
        try:
            return int(value) if value.lstrip("-").isdigit() else float(value)
        except ValueError:
            return value
    if kind == "Boolean":
        return value == "true"
    if kind in ("Vector", "Keyword", "GeoPoint"):
        text = value.strip()
        if text[:1] in ("[", "{"):
            try:
                return json.loads(text)
            except ValueError:
                return value
    return value


def decode_fields(doc_id_value: str | None, fields: Any) -> dict:
    out: dict = {} if doc_id_value is None else {"id": doc_id_value}
    for f in fields or []:
        name = f.get("name")
        if not name or name == "id" and doc_id_value is not None:
            continue
        out[name] = decode_value(f.get("value"), f.get("field_type"))
    return out


def decode_hit(raw: Mapping) -> dict:
    """A wire hit as ``{"id", "score", "document", ...}``; user data only in ``document``."""
    hit: dict = {
        "id": raw.get("doc_id", ""),
        "score": raw.get("score"),
        "document": decode_fields(raw.get("doc_id", ""), raw.get("fields")),
    }
    for key in ("highlight", "rank_details", "fused_score", "rerank_score", "sort"):
        if raw.get(key) is not None:
            hit[key] = raw[key]
    return hit


def decode_search(raw: Mapping) -> dict:
    """A wire search response as the shared result model (SDK.md "Search result")."""
    hits = [decode_hit(h) for h in raw.get("results") or []]
    relation = raw.get("total_hits_relation") or "eq"
    result: dict = {
        "hits": hits,
        "total": raw.get("total_hits", len(hits)),
        "total_exact": relation != "gte",
        "diagnostics": {k: raw[k] for k in DIAGNOSTIC_KEYS if raw.get(k) is not None},
    }
    if raw.get("aggregations") is not None:
        result["aggregations"] = raw["aggregations"]
    return result
