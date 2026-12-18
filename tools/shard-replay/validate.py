"""Compare exact replay against both the original and compacted merged snapshots."""

import argparse, csv, hashlib, time, statistics, math
from contextlib import ExitStack
from pathlib import Path
from replay import Cluster, require
from snapshot import catalog, manifest, part

suite = [
    ("contract", 10, None),
    ("payment", 10, None),
    ("payment order", 10, {"term": {"team": "blue"}}),
    ("uncommon", 10, None),
    ("missing", 10, None),
    ("shared", 10, {"term": {"team": "gold"}}),
    ("code7", 10, None),
    ("order appeal", 10, None),
    ("payment", 50, {"term": {"team": "blue"}}),
    ("payment", 1, {"term": {"team": "gold"}}),
]


def exercise(opts):
    reference = {}
    with opts.out.open("x") as stream:
        w = csv.writer(stream)
        w.writerow("layout segments path request ms count digest".split())
        for label, root in [("original", opts.source), ("compacted", opts.dest)]:
            opts.root = root
            segments = sum(
                len(manifest(part(root, i))["segments"])
                for i in range(len(catalog(root)[1]))
            )
            with ExitStack() as stack:
                a, b = Cluster(stack, opts, True), Cluster(stack, opts)
                timings = {a: [], b: []}
                for i in range(-20, opts.samples):
                    j = i % len(suite)
                    for c in ((a, b) if (i // len(suite) + i) % 2 else (b, a)):
                        start = time.perf_counter()
                        answer = c.query(*suite[j])[0]
                        ms = (time.perf_counter() - start) * 1000
                        require(
                            reference.setdefault(j, answer) == answer,
                            f"parity failed on case {j}",
                        )
                        if i >= 0:
                            timings[c].append(ms)
                            w.writerow(
                                [
                                    label,
                                    segments,
                                    c.mode,
                                    i,
                                    round(ms, 5),
                                    answer[0],
                                    hashlib.sha256(repr(answer).encode()).hexdigest(),
                                ]
                            )
                for c, t in timings.items():
                    print(
                        label,
                        segments,
                        c.mode,
                        "p50/p95 ms",
                        round(statistics.median(t), 3),
                        round(sorted(t)[math.ceil(0.95 * len(t)) - 1], 3),
                        flush=True,
                    )
                b.nodes[0].close()
                b.cache.clear()
                require(
                    b.query(*suite[1])[0] == reference[1] and b.moves > 0, "lost shard"
                )
                b.nodes[1].close()
                try:
                    b.query(*suite[1])
                except RuntimeError:
                    pass
                else:
                    raise AssertionError("returned incomplete result")
                print("worker loss recovered, double loss rejected", flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for name in ["worker", "source", "dest", "out"]:
        p.add_argument(name, type=Path)
    p.add_argument("--samples", type=int, default=200)
    p.set_defaults(hosts=["local"] * 4, threads=1, entries=512, timeout=30)
    exercise(p.parse_args())
