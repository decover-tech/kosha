#!/usr/bin/env python3
"""Replay turbopuffer primitive traffic against Kosha (#732).

The acceptance gate for moving a turbopuffer-shaped application to Kosha:
a recording of the application's turbopuffer calls (writes and queries,
with turbopuffer's responses) is replayed through the reference adapter
(`adapter.py`) against a Kosha `/v1` deployment, and every response is
compared with the recorded one:

- ranked queries (BM25, composite `Sum` / `Max`, token filters, attribute
  order): the same ids in the same order. Rows whose recorded scores tie
  (within `--score-tolerance`, 1% relative) may come back in any order
  among themselves.
- counts and grouped counts: exactly equal.
- kNN: tie-tolerant recall@10, averaged over the kNN queries, at least
  `--knn-recall` (0.95).

Mismatches are reported by primitive. Real recordings hold customer data:
keep them outside this repository and pass them with `--recording`. The
synthetic fixtures under `fixtures/` (built by `make_fixtures.py`) exercise
the same path.

Recording format, one JSON object per line:

    {"kind": "write", "namespace": "ns", "request": {<turbopuffer write>}}
    {"kind": "query", "namespace": "ns", "request": {<query>}, "response": {<turbopuffer response>}}
    {"kind": "multi_query", "namespace": "ns", "request": {"queries": [...]},
     "response": {"results": [<response>, ...]}}

Usage:
    python3 scripts/turbopuffer_replay/replay.py --kosha http://localhost:8080
    python3 scripts/turbopuffer_replay/replay.py --kosha URL --api-key KEY \\
        --recording /private/app.jsonl --schema /private/schema.json --namespace-prefix replay-
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

sys.path.insert(0, str(Path(__file__).resolve().parent))
import adapter  # noqa: E402

HERE = Path(__file__).resolve().parent
FIXTURES = HERE / "fixtures"
TIE_EPSILON = 1e-6
# BM25 engines differ in how they count rows that are overwritten or
# deleted but not yet compacted away, so lexical scores agree only to
# within a fraction of a percent. Recorded rows whose scores are this close
# (relative) are a tie group.
SCORE_TOLERANCE = 0.01
RANKED = ("bm25", "composite_rank", "token_filter", "filter_order")

Transport = Callable[[str, dict], "tuple[int, Any]"]


class HttpTransport:
    """`POST {base}{path}` with a JSON body, returning `(status, json)`."""

    def __init__(self, base: str, api_key: str | None = None, timeout: float = 30.0):
        self.base = base.rstrip("/")
        self.api_key = api_key
        self.timeout = timeout

    def __call__(self, path: str, body: dict) -> tuple[int, Any]:
        req = urllib.request.Request(
            self.base + path,
            data=json.dumps(body).encode(),
            headers={"content-type": "application/json"},
            method="POST",
        )
        if self.api_key:
            req.add_header("authorization", f"Bearer {self.api_key}")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return resp.status, json.loads(resp.read() or b"null")
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, json.loads(raw)
            except ValueError:
                return e.code, raw.decode(errors="replace")


@dataclass
class PrimitiveReport:
    calls: int = 0
    mismatches: int = 0
    examples: list = field(default_factory=list)

    def fail(self, example: dict, limit: int = 5) -> None:
        self.mismatches += 1
        if len(self.examples) < limit:
            self.examples.append(example)


@dataclass
class Report:
    primitives: dict = field(default_factory=dict)
    knn_recalls: list = field(default_factory=list)
    knn_gate: float = 0.95
    score_tolerance: float = SCORE_TOLERANCE

    def of(self, name: str) -> PrimitiveReport:
        return self.primitives.setdefault(name, PrimitiveReport())

    @property
    def knn_recall(self) -> float | None:
        if not self.knn_recalls:
            return None
        return sum(self.knn_recalls) / len(self.knn_recalls)

    def passed(self) -> bool:
        exact = all(
            p.mismatches == 0 for name, p in self.primitives.items() if name != "knn"
        )
        recall = self.knn_recall
        return exact and (recall is None or recall >= self.knn_gate)

    def as_json(self) -> dict:
        return {
            "passed": self.passed(),
            "knn_recall_at_10": self.knn_recall,
            "knn_gate": self.knn_gate,
            "primitives": {
                name: {"calls": p.calls, "mismatches": p.mismatches, "examples": p.examples}
                for name, p in sorted(self.primitives.items())
            },
        }

    def table(self) -> str:
        lines = [f"{'primitive':<16} {'calls':>6} {'mismatches':>10}"]
        for name, p in sorted(self.primitives.items()):
            lines.append(f"{name:<16} {p.calls:>6} {p.mismatches:>10}")
        if self.knn_recall is not None:
            lines.append(
                f"knn recall@10 {self.knn_recall:.4f} (gate {self.knn_gate:.2f}) over "
                f"{len(self.knn_recalls)} queries"
            )
        lines.append("PASS" if self.passed() else "FAIL")
        return "\n".join(lines)


def _score(row: dict) -> float | None:
    for key in ("$score", "$dist", "dist", "score"):
        if row.get(key) is not None:
            return float(row[key])
    return None


def _tie_groups(rows: list[dict], tolerance: float = TIE_EPSILON) -> list[list[dict]]:
    groups: list[list[dict]] = []
    for row in rows:
        s = _score(row)
        last = groups[-1][-1] if groups else None
        ls = _score(last) if last else None
        if (
            last is not None
            and s is not None
            and ls is not None
            and math.isclose(s, ls, rel_tol=tolerance, abs_tol=TIE_EPSILON)
        ):
            groups[-1].append(row)
        else:
            groups.append([row])
    return groups


def ranked_mismatch(
    expected: list[dict], actual: list[dict], tolerance: float = TIE_EPSILON
) -> str | None:
    """Why `actual` does not match `expected` id for id, or `None`. Rows
    of one recorded tie group (scores within `tolerance`, relative) may come
    back in any order; at the cut-off a tie group may be filled by other ids
    that tie with it in Kosha too."""
    exp_ids = [str(r["id"]) for r in expected]
    act_ids = [str(r["id"]) for r in actual]
    if len(exp_ids) != len(act_ids):
        return f"expected {len(exp_ids)} rows, got {len(act_ids)}"
    groups = _tie_groups(expected, tolerance)
    at = 0
    for gi, group in enumerate(groups):
        want = {str(r["id"]) for r in group}
        got_rows = actual[at : at + len(group)]
        got = {str(r["id"]) for r in got_rows}
        at += len(group)
        if want == got:
            continue
        boundary = gi == len(groups) - 1 and len(group) > 1
        scores = [_score(r) for r in got_rows]
        if (
            boundary
            and None not in scores
            and math.isclose(max(scores), min(scores), rel_tol=tolerance, abs_tol=TIE_EPSILON)
        ):
            continue
        return f"rank {at - len(group)}: expected {sorted(want)}, got {sorted(got)}"
    return None


def knn_recall(expected: list[dict], actual: list[dict], k: int = 10) -> float:
    """Tie-tolerant recall@k: a returned id that is not in the recorded
    top k still counts when the recording's last rows tie at the cut-off
    and the id fills one of those tied slots in Kosha's answer."""
    exp = expected[:k]
    if not exp:
        return 1.0
    exp_ids = {str(r["id"]) for r in exp}
    act = actual[:k]
    hits = sum(1 for r in act if str(r["id"]) in exp_ids)
    groups = _tie_groups(exp)
    if len(groups[-1]) > 1 and len(exp) == k:
        # Ids outside the recording may fill the tied tail's slots.
        tail = {str(r["id"]) for r in groups[-1]}
        missing_tail = len(tail - {str(r["id"]) for r in act})
        outsiders = sum(1 for r in act if str(r["id"]) not in exp_ids)
        hits += min(missing_tail, outsiders)
    return min(hits, len(exp)) / len(exp)


def compare(query: dict, expected: dict, actual_status: int, actual: Any, report: Report) -> None:
    name = adapter.primitive(query)
    rep = report.of(name)
    rep.calls += 1
    if actual_status != 200:
        rep.fail({"query": query, "status": actual_status, "error": actual})
        if name == "knn":
            report.knn_recalls.append(0.0)
        return
    got = adapter.query_response(query, actual)
    if name in RANKED:
        why = ranked_mismatch(expected.get("rows", []), got["rows"], report.score_tolerance)
        if why:
            rep.fail({"query": query, "why": why})
    elif name == "knn":
        recall = knn_recall(expected.get("rows", []), got["rows"])
        report.knn_recalls.append(recall)
        # The gate is on the mean; a single approximate answer below it is
        # shown, not failed.
        if recall < report.knn_gate and len(rep.examples) < 5:
            rep.examples.append({"query": query, "recall_at_10": recall})
    elif name == "count":
        if expected.get("aggregations") != got["aggregations"]:
            rep.fail({"query": query, "expected": expected.get("aggregations"), "got": got["aggregations"]})
    elif name == "group_count":
        attr = query["group_by"][0]
        agg = next(iter(query["aggregate_by"]))

        def groups(rows: list[dict]) -> dict:
            return {str(r[attr]): r[agg] for r in rows}

        want = groups(expected.get("aggregation_groups", []))
        have = groups(got["aggregation_groups"])
        if want != have:
            rep.fail({"query": query, "expected": want, "got": have})


def replay(
    records: list[dict],
    transport: Transport,
    schema: dict,
    namespace: Callable[[str], str] = lambda ns: ns,
    knn_gate: float = 0.95,
    flush_before_queries: bool = True,
    score_tolerance: float = SCORE_TOLERANCE,
) -> Report:
    report = Report(knn_gate=knn_gate, score_tolerance=score_tolerance)
    created: set[str] = set()
    dirty: set[str] = set()

    def ns_path(ns: str, suffix: str) -> str:
        return f"/v1/namespaces/{namespace(ns)}/{suffix}"

    for record in records:
        ns = record["namespace"]
        if ns not in created:
            transport("/v1/namespaces", {"namespace": namespace(ns)})
            created.add(ns)
        kind = record["kind"]
        if kind == "write":
            rep = report.of("write")
            rep.calls += 1
            try:
                requests = adapter.write_requests(record["request"], schema)
            except adapter.Unsupported as e:
                report.of("unsupported").fail({"request": record["request"], "why": str(e)})
                continue
            for suffix, body in requests:
                status, resp = transport(ns_path(ns, suffix), body)
                if status != 200:
                    rep.fail({"request": record["request"], "status": status, "error": resp})
                    continue
                want = (record.get("response") or {}).get("statuses")
                if want is not None and "condition" in body:
                    have = [r["status"] for r in resp.get("results", [])]
                    if want != have:
                        rep.fail({"request": record["request"], "expected": want, "got": have})
            dirty.add(ns)
            continue
        if flush_before_queries and ns in dirty:
            transport(ns_path(ns, "flush"), {})
            dirty.discard(ns)
        if kind == "query":
            queries, responses = [record["request"]], [record["response"]]
        elif kind == "multi_query":
            queries = record["request"]["queries"]
            responses = record["response"]["results"]
        else:
            report.of("unsupported").fail({"record": record, "why": f"kind {kind!r}"})
            continue
        try:
            bodies = [adapter.search_body(q) for q in queries]
        except adapter.Unsupported as e:
            report.of("unsupported").fail({"request": record["request"], "why": str(e)})
            continue
        if kind == "query":
            status, resp = transport(ns_path(ns, "search"), bodies[0])
            results = [(status, resp)]
        else:
            batch = report.of("msearch")
            batch.calls += 1
            status, resp = transport(ns_path(ns, "msearch"), {"queries": bodies})
            if status != 200 or len(resp.get("responses", [])) != len(bodies):
                batch.fail({"request": record["request"], "status": status, "error": resp})
                results = [(status, resp)] * len(bodies)
            else:
                results = [
                    (item["status"], item.get("result", item.get("error")))
                    for item in resp["responses"]
                ]
        for query, expected, (status, body) in zip(queries, responses, results):
            compare(query, expected, status, body, report)
    return report


def load_jsonl(path: Path) -> list[dict]:
    with open(path) as f:
        return [json.loads(line) for line in f if line.strip()]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--kosha", default=os.environ.get("KOSHA_HOST", "http://localhost:8080"))
    ap.add_argument("--api-key", default=os.environ.get("KOSHA_API_KEY"))
    ap.add_argument("--recording", type=Path, default=FIXTURES / "recording.jsonl")
    ap.add_argument("--schema", type=Path, default=FIXTURES / "schema.json")
    ap.add_argument("--namespace-prefix", default="", help="prefix for every replayed namespace")
    ap.add_argument("--knn-recall", type=float, default=0.95)
    ap.add_argument(
        "--score-tolerance",
        type=float,
        default=SCORE_TOLERANCE,
        help="recorded lexical scores this close (relative) may swap order",
    )
    ap.add_argument("--report", type=Path, help="write the JSON report here")
    args = ap.parse_args(argv)
    report = replay(
        load_jsonl(args.recording),
        HttpTransport(args.kosha, args.api_key),
        json.loads(args.schema.read_text()),
        namespace=lambda ns: args.namespace_prefix + ns,
        knn_gate=args.knn_recall,
        score_tolerance=args.score_tolerance,
    )
    print(report.table())
    if args.report:
        args.report.write_text(json.dumps(report.as_json(), indent=2) + "\n")
    else:
        failing = {k: v for k, v in report.as_json()["primitives"].items() if v["mismatches"]}
        if failing:
            print(json.dumps(failing, indent=2))
    return 0 if report.passed() else 1


if __name__ == "__main__":
    sys.exit(main())
