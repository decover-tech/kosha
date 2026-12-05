#!/usr/bin/env python3
"""Build the synthetic turbopuffer recording under `fixtures/` (#732).

A seeded corpus is written the way a turbopuffer application writes it
(batched upserts, conditional upserts including stale replays, a patch,
deletes), then queried with every primitive the replay covers. The
recorded responses come from an independent brute-force reference in this
file (BM25, cosine kNN, filters, counts, groups), not from Kosha.

    python3 scripts/turbopuffer_replay/make_fixtures.py          # rewrite fixtures/
    python3 scripts/turbopuffer_replay/make_fixtures.py --check  # fail on drift
"""

from __future__ import annotations

import argparse
import json
import math
import random
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
FIXTURES = HERE / "fixtures"
NS = "tpuf-synthetic"
SEED = 732
DOCS = 240
DIMS = 8
K1, B = 1.2, 0.75
VOCAB = (
    "alpha bravo charlie delta echo foxtrot golf hotel india juliet kilo lima "
    "mike november oscar papa quebec romeo sierra tango uniform victor whiskey "
    "xray yankee zulu amber cobalt jade onyx"
).split()
CATEGORIES = ["contracts", "filings", "memos", "notices", "orders"]
TIERS = ["gold", "silver", "bronze"]
SCHEMA = {
    "title": "Text",
    "body": "Text",
    "category": "Keyword",
    "tier": "Keyword",
    "price": "Integer",
    "version": "Integer",
    "vector": "Vector",
}


def corpus(rng: random.Random) -> list[dict]:
    rows = []
    for i in range(DOCS):
        rows.append(
            {
                "id": f"doc-{i:04d}",
                "title": " ".join(rng.choices(VOCAB[:12], k=rng.randint(2, 5))),
                "body": " ".join(rng.choices(VOCAB, k=rng.randint(6, 18))),
                "category": rng.choice(CATEGORIES),
                "tier": rng.choice(TIERS),
                "price": rng.randint(1, 500),
                "version": 1,
                "vector": [round(rng.uniform(-1, 1), 4) for _ in range(DIMS)],
            }
        )
    return rows


# ── Reference state and evaluation ─────────────────────────────────────────


def holds(f: list, row: dict) -> bool:
    if f[0] == "And":
        return all(holds(c, row) for c in f[1])
    if f[0] == "Or":
        return any(holds(c, row) for c in f[1])
    if f[0] == "Not":
        return not holds(f[1], row)
    attr, op, operand = f
    value = row.get(attr) if attr != "id" else row["id"]
    tokens = str(value).lower().split() if value is not None else []
    if op == "Eq":
        return value == operand
    if op == "NotEq":
        return value != operand
    if op == "In":
        return value in operand
    if op == "NotIn":
        return value not in operand
    if value is None:
        return False
    if op in ("Lt", "Lte", "Gt", "Gte"):
        return {"Lt": value < operand, "Lte": value <= operand, "Gt": value > operand, "Gte": value >= operand}[op]
    want = operand if isinstance(operand, list) else operand.lower().split()
    if op == "ContainsAllTokens":
        return all(t in tokens for t in want)
    if op == "ContainsAnyToken":
        return any(t in tokens for t in want)
    if op == "ContainsTokenSequence":
        n = len(want)
        return any(tokens[i : i + n] == want for i in range(len(tokens) - n + 1))
    raise ValueError(op)


def apply_write(state: dict, write: dict) -> list[str] | None:
    statuses = None
    if "upsert_rows" in write:
        cond = write.get("upsert_condition")
        statuses = [] if cond is not None else None
        for row in write["upsert_rows"]:
            ok = condition_holds(cond, state.get(row["id"]), row)
            if statuses is not None:
                statuses.append("applied" if ok else "skipped")
            if ok:
                state[row["id"]] = dict(row)
    if "patch_rows" in write:
        for row in write["patch_rows"]:
            merged = dict(state.get(row["id"], {}))
            merged.update(row)
            state[row["id"]] = merged
    for i in write.get("deletes", []):
        state.pop(i, None)
    if "delete_by_filter" in write:
        for i in [i for i, r in state.items() if holds(write["delete_by_filter"], r)]:
            del state[i]
    return statuses


def condition_holds(cond: list | None, stored: dict | None, new: dict) -> bool:
    if cond is None:
        return True
    if cond[2] is None:
        return stored is None
    if stored is None:
        return True
    attr = cond[0]
    a, b = stored.get(attr), new.get(attr)
    if a is None or b is None:
        return False
    return {"Lt": a < b, "Lte": a <= b, "Eq": a == b}[cond[1]]


def bm25(state: dict, field: str, query: str) -> dict[str, float]:
    docs = {i: r[field].lower().split() for i, r in state.items() if r.get(field)}
    n = len(docs)
    avgdl = sum(len(t) for t in docs.values()) / n
    terms = list(dict.fromkeys(query.lower().split()))
    scores: dict[str, float] = {}
    for term in terms:
        df = sum(1 for t in docs.values() if term in t)
        if df == 0:
            continue
        idf = math.log(1 + (n - df + 0.5) / (df + 0.5))
        for i, toks in docs.items():
            tf = toks.count(term)
            if tf:
                norm = tf + K1 * (1 - B + B * len(toks) / avgdl)
                scores[i] = scores.get(i, 0.0) + idf * tf * (K1 + 1) / norm
    return scores


def ranked(scores: dict[str, float], k: int) -> list[dict]:
    order = sorted(scores.items(), key=lambda kv: (-kv[1], kv[0]))[:k]
    return [{"id": i, "$score": round(s, 9)} for i, s in order]


def answer(state: dict, q: dict) -> dict:
    rows = [r for r in state.values() if "filters" not in q or holds(q["filters"], r)]
    live = {r["id"]: r for r in rows}
    k = q.get("top_k", 10)
    if "aggregate_by" in q:
        name = next(iter(q["aggregate_by"]))
        if q.get("group_by"):
            attr = q["group_by"][0]
            counts: dict = {}
            for r in rows:
                counts[r[attr]] = counts.get(r[attr], 0) + 1
            return {"aggregation_groups": [{attr: g, name: c} for g, c in sorted(counts.items())]}
        return {"aggregations": {name: len(rows)}}
    rank_by = q["rank_by"]
    if rank_by[0] in ("Sum", "Max"):
        combined: dict[str, float] = {}
        for clause in rank_by[1]:
            weight = 1.0
            if clause[0] == "Product":
                weight, clause = float(clause[1][0]), clause[1][1]
            if len(clause) == 3 and clause[1] == "BM25":
                part = bm25(state, clause[0], clause[2])
            else:
                part = {i: 1.0 for i, r in state.items() if holds(clause, r)}
            for i, s in part.items():
                if i not in live:
                    continue
                s *= weight
                if rank_by[0] == "Sum":
                    combined[i] = combined.get(i, 0.0) + s
                else:
                    combined[i] = max(combined.get(i, 0.0), s)
        return {"rows": ranked(combined, k)}
    if rank_by[1] == "BM25":
        scores = bm25(state, rank_by[0], rank_by[2])
        return {"rows": ranked({i: s for i, s in scores.items() if i in live}, k)}
    if rank_by[1] == "ANN":
        v = rank_by[2]

        def dist(u: list[float]) -> float:
            dot = sum(a * b for a, b in zip(u, v))
            return 1 - dot / (math.sqrt(sum(a * a for a in u)) * math.sqrt(sum(b * b for b in v)))

        order = sorted(rows, key=lambda r: (dist(r["vector"]), r["id"]))[:k]
        return {"rows": [{"id": r["id"], "$dist": round(dist(r["vector"]), 9)} for r in order]}
    attr, direction = rank_by
    order = sorted(rows, key=lambda r: r["id"])
    order.sort(key=lambda r: r[attr], reverse=direction == "desc")
    return {"rows": [{"id": r["id"]} for r in order[:k]]}


# ── The recording ──────────────────────────────────────────────────────────


def queries(rng: random.Random) -> list[dict]:
    out: list[dict] = []
    for _ in range(6):
        out.append({"rank_by": ["title", "BM25", " ".join(rng.sample(VOCAB[:12], 2))], "top_k": 10})
    out.append({"rank_by": ["body", "BM25", "alpha zulu"], "top_k": 10, "filters": ["tier", "Eq", "gold"]})
    out.append(
        {
            "rank_by": ["Sum", [["title", "BM25", "alpha bravo"], ["body", "BM25", "alpha bravo"]]],
            "top_k": 10,
        }
    )
    out.append(
        {
            "rank_by": [
                "Sum",
                [
                    ["Product", [2, ["title", "BM25", "charlie"]]],
                    ["body", "BM25", "charlie delta"],
                    ["Product", [0.5, ["tier", "Eq", "gold"]]],
                ],
            ],
            "top_k": 10,
            "filters": ["price", "Lt", 400],
        }
    )
    out.append(
        {"rank_by": ["Max", [["title", "BM25", "echo"], ["body", "BM25", "echo golf"]]], "top_k": 10}
    )
    out.append(
        {"rank_by": ["price", "asc"], "top_k": 10, "filters": ["body", "ContainsAllTokens", "alpha bravo"]}
    )
    out.append(
        {"rank_by": ["price", "desc"], "top_k": 10, "filters": ["body", "ContainsAnyToken", ["jade", "onyx"]]}
    )
    out.append(
        {"rank_by": ["id", "asc"], "top_k": 20, "filters": ["body", "ContainsTokenSequence", "alpha bravo"]}
    )
    out.append(
        {
            "rank_by": ["price", "asc"],
            "top_k": 15,
            "filters": ["And", [["category", "In", ["memos", "orders"]], ["Not", ["tier", "Eq", "bronze"]]]],
        }
    )
    for _ in range(12):
        v = [round(rng.uniform(-1, 1), 4) for _ in range(DIMS)]
        q = {"rank_by": ["vector", "ANN", v], "top_k": 10}
        if len(out) % 3 == 0:
            q["filters"] = ["category", "Eq", rng.choice(CATEGORIES)]
        out.append(q)
    out.append({"aggregate_by": {"n": ["Count"]}})
    out.append({"aggregate_by": {"n": ["Count"]}, "filters": ["Or", [["tier", "Eq", "gold"], ["price", "Gte", 450]]]})
    out.append({"aggregate_by": {"n": ["Count"]}, "group_by": ["category"]})
    out.append({"aggregate_by": {"n": ["Count"]}, "group_by": ["tier"], "filters": ["price", "Lte", 250]})
    return out


def build() -> tuple[list[dict], dict]:
    rng = random.Random(SEED)
    rows = corpus(rng)
    state: dict = {}
    writes: list[dict] = []
    for start in range(0, len(rows), 60):
        writes.append({"upsert_rows": rows[start : start + 60]})
    newer = ["version", "Lt", ["$ref_new", "version"]]
    bumped = [dict(rows[i], version=3, title=rows[i]["title"] + " kilo") for i in range(0, 20, 2)]
    writes.append({"upsert_rows": bumped, "upsert_condition": newer})
    stale = [dict(rows[i], version=2, title="lima lima") for i in range(0, 30, 3)]
    writes.append({"upsert_rows": stale, "upsert_condition": newer})
    writes.append(
        {"upsert_rows": [dict(rows[1], id="doc-new-1"), dict(rows[3])], "upsert_condition": ["id", "Eq", None]}
    )
    writes.append({"patch_rows": [{"id": rows[5]["id"], "tier": "gold", "price": 7}]})
    writes.append({"deletes": [rows[7]["id"], rows[9]["id"]]})
    writes.append({"delete_by_filter": ["And", [["category", "Eq", "notices"], ["price", "Gt", 480]]]})
    records = []
    for w in writes:
        statuses = apply_write(state, w)
        record = {"kind": "write", "namespace": NS, "request": w}
        if statuses is not None:
            record["response"] = {"statuses": statuses}
        records.append(record)
    qs = queries(rng)
    for q in qs[:-4]:
        records.append({"kind": "query", "namespace": NS, "request": q, "response": answer(state, q)})
    batch = qs[-4:] + qs[:2]
    records.append(
        {
            "kind": "multi_query",
            "namespace": NS,
            "request": {"queries": batch},
            "response": {"results": [answer(state, q) for q in batch]},
        }
    )
    return records, SCHEMA


def render() -> dict[str, str]:
    records, schema = build()
    return {
        "recording.jsonl": "".join(json.dumps(r, sort_keys=True) + "\n" for r in records),
        "schema.json": json.dumps(schema, indent=2, sort_keys=True) + "\n",
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--check", action="store_true", help="fail when fixtures/ is stale")
    args = ap.parse_args(argv)
    stale = []
    for name, text in render().items():
        path = FIXTURES / name
        if args.check:
            if not path.exists() or path.read_text() != text:
                stale.append(name)
        else:
            FIXTURES.mkdir(exist_ok=True)
            path.write_text(text)
    if stale:
        print(f"stale fixtures: {stale}; run {Path(__file__).name}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
