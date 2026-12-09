"""Typed builders for native filters and aggregations (issue #593).

Each builder returns the plain native clause, so a built filter and a
hand-written one are interchangeable. Filter values travel as strings on
the wire; numbers, booleans and dates are converted here.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Sequence

from .native import KoshaConfigError


def _value(v: Any) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float, str)):
        return str(v)
    if isinstance(v, (datetime, date)):
        return v.isoformat()
    raise KoshaConfigError(f"filter value {v!r} must be a string, number, boolean or date")


def _field(name: Any) -> str:
    if not isinstance(name, str) or not name:
        raise KoshaConfigError("filter field must be a non-empty string")
    return name


def eq(field: str, value: Any) -> dict:
    """``field`` has ``value`` (any value of a list field)."""
    return {"term": {_field(field): _value(value)}}


def any_of(field: str, values: Any) -> dict:
    """``field`` has one of ``values``."""
    values = list(values)
    if not values:
        raise KoshaConfigError("any_of needs at least one value")
    return {"terms": {_field(field): [_value(v) for v in values]}}


def range_(field: str, *, gt: Any = None, gte: Any = None, lt: Any = None, lte: Any = None) -> dict:
    """``field`` is within the bounds given (numbers or dates)."""
    bounds = {k: _value(v) for k, v in (("gt", gt), ("gte", gte), ("lt", lt), ("lte", lte)) if v is not None}
    if not bounds:
        raise KoshaConfigError("range needs at least one of gt, gte, lt, lte")
    return {"range": {_field(field): bounds}}


def prefix(field: str, value: str) -> dict:
    """A keyword ``field`` starts with ``value``."""
    return {"prefix": {_field(field): _value(value)}}


def exists(field: str) -> dict:
    return {"exists": {"field": _field(field)}}


def missing(field: str) -> dict:
    return not_(exists(field))


def all_of(*clauses: dict) -> dict:
    return {"bool": {"must": _clauses(clauses)}}


def either(*clauses: dict, minimum_should_match: int = 1) -> dict:
    return {"bool": {"should": _clauses(clauses), "minimum_should_match": minimum_should_match}}


def not_(*clauses: dict) -> dict:
    return {"bool": {"must_not": _clauses(clauses)}}


def geo_distance(field: str, lat: float, lon: float, distance: str) -> dict:
    return {"geo_distance": {"distance": distance, _field(field): {"lat": lat, "lon": lon}}}


def geo_bounding_box(field: str, top: float, left: float, bottom: float, right: float) -> dict:
    return {
        "geo_bounding_box": {
            _field(field): {
                "top_left": {"lat": top, "lon": left},
                "bottom_right": {"lat": bottom, "lon": right},
            }
        }
    }


def geo_polygon(field: str, points: Sequence[Any]) -> dict:
    return {"geo_polygon": {_field(field): {"points": list(points)}}}


def _clauses(clauses: tuple) -> list:
    if not clauses:
        raise KoshaConfigError("a boolean filter needs at least one clause")
    for c in clauses:
        if not isinstance(c, dict) or len(c) != 1:
            raise KoshaConfigError(f"not a filter clause: {c!r}")
    return list(clauses)


def normalize(clause: Any) -> Any:
    """A hand-written filter with numbers/booleans in value clauses, as strings."""
    if isinstance(clause, list):
        return [normalize(c) for c in clause]
    if not isinstance(clause, dict):
        return clause
    out = {}
    for k, v in clause.items():
        if k in ("term", "terms", "range", "prefix") and isinstance(v, dict):
            out[k] = {f: _norm_value(x) for f, x in v.items()}
        else:
            out[k] = normalize(v)
    return out


def _norm_value(v: Any) -> Any:
    if isinstance(v, list):
        return [_value(x) for x in v]
    if isinstance(v, dict):
        return {k: _value(x) if k in ("gt", "gte", "lt", "lte") else x for k, x in v.items()}
    return _value(v)


# Aggregations ------------------------------------------------------------


def terms(field: str, size: int = 10, **sub: dict) -> dict:
    return _agg("terms", {"field": _field(field), "size": size}, sub)


def histogram(field: str, interval: float, **sub: dict) -> dict:
    return _agg("histogram", {"field": _field(field), "interval": interval}, sub)


def date_histogram(field: str, *, fixed_interval: str | None = None, calendar_interval: str | None = None, time_zone: str | None = None, **sub: dict) -> dict:
    if (fixed_interval is None) == (calendar_interval is None):
        raise KoshaConfigError("date_histogram needs exactly one of fixed_interval and calendar_interval")
    body: dict = {"field": _field(field)}
    if fixed_interval is not None:
        body["fixed_interval"] = fixed_interval
    if calendar_interval is not None:
        body["calendar_interval"] = calendar_interval
    if time_zone is not None:
        body["time_zone"] = time_zone
    return _agg("date_histogram", body, sub)


def metric(kind: str, field: str) -> dict:
    """``min``, ``max``, ``sum``, ``avg``, ``value_count`` or ``cardinality`` of ``field``."""
    if kind not in ("min", "max", "sum", "avg", "value_count", "cardinality"):
        raise KoshaConfigError(f"unknown metric {kind!r}")
    return {kind: {"field": _field(field)}}


def _agg(kind: str, body: dict, sub: dict) -> dict:
    agg: dict = {kind: body}
    if sub:
        agg["aggs"] = sub
    return agg
