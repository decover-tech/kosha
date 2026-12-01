#!/usr/bin/env python3
"""Markdown table of the sustained-throughput phases (#698).

Reads every tp_c<N>.json (query_bench.py --concurrency) under the given
results directories and prints, per level: achieved QPS (successful
requests only), errors by status (429 = admission shed), latency, server
CPU-ms per request, server cores busy, peak RSS and the load generator's
own CPU. With several directories (one per experiment arm) the rows are
grouped by directory, so arms can be compared side by side.

The CPU-bound ceiling column is host cores x 1000 / CPU-ms per request:
the QPS this server could reach if every core did nothing but this work.
A measured QPS well below it means something other than CPU (admission
slots, locks, the client) is the limit.

Usage: throughput_report.py <results-dir> [<results-dir> ...]
"""

import json
import re
import sys
from pathlib import Path


def fmt(v, digits=1):
    if v is None or v != v:
        return "-"
    return f"{v:,.{digits}f}"


def rows(root: Path):
    found = []
    for f in root.rglob("tp_c*.json"):
        m = re.fullmatch(r"tp_c(\d+)", f.stem)
        if m:
            found.append((int(m.group(1)), f))
    return sorted(found)


def main(argv: list[str]) -> int:
    if not argv:
        print(__doc__)
        return 2
    lines = []
    for arg in argv:
        root = Path(arg)
        for conc, f in rows(root):
            d = json.loads(f.read_text())
            res = (d.get("internals") or {}).get("resources") or {}
            cpu_ms = res.get("server_cpu_ms_per_request")
            cores = (res.get("server_cpu_cores") or {}).get("mean")
            host = res.get("host_cpus")
            ceiling = host * 1000 / cpu_ms if host and cpu_ms else None
            rss = (res.get("server_rss_mb") or {}).get("max")
            kinds = d.get("errors_by_kind") or {}
            errs = ", ".join(f"{k}: {v}" for k, v in kinds.items()) or "0"
            client = d.get("client_cpu_cores")
            flag = " ⚠️" if d.get("client_bound_suspect") else ""
            lines.append(
                f"| {root.name} | {conc} | **{fmt(d.get('achieved_qps'))}** | {errs} "
                f"| {fmt(d.get('p50_ms'))} / {fmt(d.get('p99_ms'))} | {fmt(cpu_ms)} "
                f"| {fmt(cores)} | {fmt(ceiling, 0)} | {fmt(rss / 1024 if rss else None, 2)} "
                f"| {fmt(client, 2)}{flag} |"
            )
    if not lines:
        return 0
    print("## Sustained throughput (closed loop, result cache off)\n")
    print(
        "| run | concurrency | QPS | errors | p50 / p99 ms | server CPU-ms/req "
        "| server cores (mean) | CPU-bound ceiling QPS | peak RSS GiB | client cores |"
    )
    print("|---|---|---|---|---|---|---|---|---|---|")
    print("\n".join(lines))
    print(
        "\n⚠️ = the load generator used > 0.8 of a core; it may be what caps QPS."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
