"""Paired warm BM25 replay. Emit aggregate metrics only, including on errors."""

import argparse
import json
import math
import statistics
import subprocess
import sys
import time
from contextlib import closing
from pathlib import Path

from replay import Worker
from snapshot import catalog, manifest, part, verify


class InvalidRun(Exception):
    pass


def check(ok, reason):
    if not ok:
        raise InvalidRun(reason)


def unique_keys(pairs):
    obj = dict(pairs)
    check(len(obj) == len(pairs), "duplicate input key")
    return obj


def queries(path):
    allowed = {"text", "k", "operator", "filter", "exact_total_hits", "total_hits_cap"}
    rows = []
    with path.open("rb") as stream:
        while line := stream.readline(16385):
            check(len(line) <= 16384 and len(rows) < 10000, "input limit exceeded")
            q = json.loads(line, object_pairs_hook=unique_keys)
            check(type(q) is dict and q.keys() <= allowed, "unsupported query shape")
            text = q.get("text")
            check(type(text) is str and 0 < len(text.strip()) <= 4096, "invalid text")
            check(q.get("operator") in ("and", "or"), "operator must be and/or")
            k = q.setdefault("k", 10)
            check(type(k) is int and 1 <= k <= 1000, "invalid k")
            check(
                type(q.setdefault("exact_total_hits", False)) is bool,
                "invalid count mode",
            )
            cap = q.setdefault("total_hits_cap", 10000)
            check(type(cap) is int and 1 <= cap <= 2**31 - 1, "invalid count cap")
            if "filter" in q:
                f = q["filter"]
                check(
                    type(f) is dict
                    and set(f) == {"term"}
                    and type(f["term"]) is dict
                    and len(f["term"]) == 1
                    and all(key and type(v) is str for key, v in f["term"].items()),
                    "only one exact keyword filter is supported",
                )
            rows.append(q)
    check(rows, "empty query set")
    return rows


def summary(pairs):
    def pct(values):
        ordered = sorted(values)
        return {
            "p" + str(p): round(ordered[math.ceil(len(ordered) * p / 100) - 1], 2)
            for p in (50, 95, 99)
        }

    report = {"pairs": len(pairs)}
    for arm in ("baseline", "packed"):
        report[arm] = {
            key: pct([row[arm][key] for row in pairs])
            for key in ("elapsed_us", "score_us")
        }
    ratios = [
        row["baseline"]["elapsed_us"] / row["packed"]["elapsed_us"] for row in pairs
    ]
    report.update(
        median_paired_speedup=round(statistics.median(ratios), 4),
        packed_faster=sum(r > 1 for r in ratios),
    )
    for key in ("packed_segments", "blocks", "pruned", "scored"):
        report[key] = sum(row["packed"][key] for row in pairs)
    return report


def validate(pair, measured):
    check(pair["equal"] is True, "result mismatch")
    a, b = pair["baseline"], pair["packed"]
    check(
        a["packed_segments"] == 0 and b["packed_segments"] > 0,
        "no packed comparison for at least one case",
    )
    for arm in (a, b):
        check(math.isfinite(arm["elapsed_us"]) and arm["elapsed_us"] > 0, "bad timer")
        if measured:
            check(
                arm["cold_opens"] == 0 and arm["built"] == 0,
                "reader churn or new columns during measurement",
            )


def run(args):
    cases = queries(args.queries)
    check(
        2 <= args.rounds <= 100 and args.rounds % 2 == 0, "use an even number of rounds"
    )
    check(len(cases) * args.rounds <= 100000, "too many pairs")
    check(
        1 <= args.threads <= 128 and 1 <= args.timeout <= 3600,
        "invalid execution budget",
    )
    check(
        1 <= args.cache_mib <= 1048576 and 1 <= args.column_mib <= 1048576,
        "invalid memory budget",
    )
    snap, hashes = catalog(args.root)
    shards = range(len(hashes))
    check(not (args.root / "lab").is_symlink(), "invalid snapshot path")
    for i in shards:
        check(not part(args.root, i).is_symlink(), "invalid shard path")
    verify(args.root, snap, shards)
    manifests = [manifest(part(args.root, i)) for i in shards]
    check(
        all(m.get("schema") == manifests[0].get("schema") for m in manifests),
        "mixed schemas",
    )
    entries = sum(len(m["segments"]) for m in manifests)
    del manifests
    cmd = [
        str(args.worker.resolve()),
        str(args.root.resolve()),
        snap,
        str(len(hashes)),
        "100",
        "paired",
        "1",
        "1",
        ",".join(map(str, shards)),
    ]
    # Keep local credentials and unrelated engine overrides out of the child.
    env = dict(
        RAYON_NUM_THREADS=str(args.threads),
        LAB_ENTRIES=str(entries),
        LAB_CACHE_MIB=str(args.cache_mib),
        LAB_COLUMN_MIB=str(args.column_mib),
    )
    measured = []
    groups = {}
    built = 0
    with closing(Worker(cmd, snap, env=env, stderr=subprocess.DEVNULL)) as worker:
        for turn in range(-1, args.rounds):
            for i, case in enumerate(cases):
                req = dict(
                    case,
                    snapshot=snap,
                    op="pair",
                    parts=[0],
                    id=(turn + 1) * len(cases) + i,
                    packed_first=(i + turn) % 2 == 1,
                )
                (pair,) = worker.call(req, time.monotonic() + args.timeout)
                validate(pair, turn >= 0)
                if turn < 0:
                    built += pair["packed"]["built"]
                    continue
                measured.append(pair)
                key = "-".join(
                    (
                        case["operator"],
                        "filtered" if "filter" in case else "plain",
                        "exact" if case["exact_total_hits"] else "capped",
                        pair["size"],
                    )
                )
                groups.setdefault(key, []).append(pair)
    verify(args.root, snap, shards)
    return dict(
        snapshot_sha256=snap,
        segments=entries,
        queries=len(cases),
        rounds=args.rounds,
        threads=args.threads,
        reader_cache_mib=args.cache_mib,
        column_limit_mib=args.column_mib,
        warmup_columns=built,
        column_bytes=measured[-1]["packed"]["column_bytes"],
        all=summary(measured),
        groups={k: summary(v) for k, v in groups.items()},
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("worker", type=Path)
    p.add_argument("root", type=Path)
    p.add_argument("queries", type=Path)
    p.add_argument("--rounds", type=int, default=4)
    p.add_argument("--threads", type=int, default=2)
    p.add_argument("--cache-mib", type=int, default=2048)
    p.add_argument("--column-mib", type=int, default=512)
    p.add_argument("--timeout", type=int, default=120)
    try:
        print(json.dumps(run(p.parse_args()), sort_keys=True, allow_nan=False))
    except InvalidRun as err:
        sys.exit(str(err))
    except Exception as err:
        # Exceptions from manifests, worker, JSON and filesystem may contain
        # tenant details. Keep logs safe even for a malformed private export.
        sys.exit(f"replay failed ({type(err).__name__})")
