#!/usr/bin/env python3
"""Queue wait and throughput of kosha's CI jobs, per runner label.

kosha's CI runs on one Tachyon server, not an elastic fleet, so at busy
times jobs can wait for room. This report shows how long they wait and how
much the runners get through, from GitHub's own job timings, so it measures
any runner the same way: Blacksmith before the switch, Tachyon after.

    GITHUB_TOKEN=... python3 scripts/ci/runner_report.py --repo decover-tech/kosha --hours 24

Per runner label:
  - jobs: jobs that got a runner in the window.
  - queue wait: from GitHub queueing the job to a runner starting it.
  - run time: from start to finish.
  - waited > 5 min: jobs that waited longer than five minutes.
  - never started: jobs cancelled while still queued, which a full
    runner pool shows as too.
  - peak concurrent: most jobs running at once.
  - busiest hour: most jobs started in one clock hour.

Only the standard library, so it runs on any runner.
"""

import argparse
import json
import os
import sys
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

API = "https://api.github.com"
LONG_WAIT_S = 5 * 60


def parse_ts(s):
    if not s:
        return None
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def label_of(job):
    """The runner label a job asked for (its first label)."""
    labels = job.get("labels") or []
    return labels[0] if labels else "(none)"


def percentile(values, p):
    """Nearest-rank percentile of values (p in 0..100); None if empty."""
    if not values:
        return None
    v = sorted(values)
    k = max(0, min(len(v) - 1, -(-p * len(v) // 100) - 1))
    return v[int(k)]


def peak_concurrency(intervals):
    """Most intervals (start, end) open at once. An interval ending at the
    instant another starts doesn't overlap it."""
    events = []
    for start, end in intervals:
        events.append((start, 1))
        events.append((end, -1))
    # Ends sort before starts at the same instant.
    events.sort(key=lambda e: (e[0], e[1]))
    cur = peak = 0
    for _, d in events:
        cur += d
        peak = max(peak, cur)
    return peak


def summarize(jobs, since, until):
    """Per-label stats for jobs queued in [since, until)."""
    by_label = {}
    for j in jobs:
        created = parse_ts(j.get("created_at"))
        if created is None or not (since <= created < until):
            continue
        if j.get("conclusion") == "skipped":
            continue
        s = by_label.setdefault(label_of(j), {"waits": [], "runs": [], "intervals": [], "never": 0})
        started = parse_ts(j.get("started_at"))
        completed = parse_ts(j.get("completed_at"))
        if not j.get("runner_name"):
            # Never got a runner. Cancelled while queued counts; still
            # queued at report time isn't over yet, so it doesn't.
            if j.get("status") == "completed":
                s["never"] += 1
            continue
        if started is None:
            continue
        s["waits"].append(max(0.0, (started - created).total_seconds()))
        if completed is not None and j.get("status") == "completed":
            s["runs"].append(max(0.0, (completed - started).total_seconds()))
            s["intervals"].append((started, completed))

    out = {}
    for label, s in sorted(by_label.items()):
        hours = {}
        for start, _ in s["intervals"]:
            h = start.replace(minute=0, second=0, microsecond=0)
            hours[h] = hours.get(h, 0) + 1
        busiest = max(hours.items(), key=lambda kv: (kv[1], kv[0])) if hours else None
        out[label] = {
            "jobs": len(s["waits"]),
            "never_started": s["never"],
            "wait_p50_s": percentile(s["waits"], 50),
            "wait_p90_s": percentile(s["waits"], 90),
            "wait_max_s": max(s["waits"]) if s["waits"] else None,
            "waited_over_5min": sum(1 for w in s["waits"] if w > LONG_WAIT_S),
            "run_p50_s": percentile(s["runs"], 50),
            "run_p90_s": percentile(s["runs"], 90),
            "peak_concurrent": peak_concurrency(s["intervals"]),
            "busiest_hour": busiest[0].strftime("%Y-%m-%d %H:00Z") if busiest else None,
            "busiest_hour_jobs": busiest[1] if busiest else 0,
        }
    return out


def fmt_s(v):
    if v is None:
        return "–"
    v = int(round(v))
    return f"{v // 60}m{v % 60:02d}s" if v >= 60 else f"{v}s"


def render(stats, since, until):
    lines = [
        f"## CI runners: queue wait and throughput",
        "",
        f"Jobs queued {since:%Y-%m-%d %H:%MZ} to {until:%Y-%m-%d %H:%MZ}.",
        "",
        "| Runner label | Jobs | Wait p50 | Wait p90 | Wait max | Waited > 5 min | Never started | Run p50 | Run p90 | Peak concurrent | Busiest hour |",
        "|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|---|",
    ]
    for label, s in stats.items():
        busiest = f"{s['busiest_hour_jobs']} jobs at {s['busiest_hour']}" if s["busiest_hour"] else "–"
        lines.append(
            f"| `{label}` | {s['jobs']} | {fmt_s(s['wait_p50_s'])} | {fmt_s(s['wait_p90_s'])} | "
            f"{fmt_s(s['wait_max_s'])} | {s['waited_over_5min']} | {s['never_started']} | "
            f"{fmt_s(s['run_p50_s'])} | {fmt_s(s['run_p90_s'])} | {s['peak_concurrent']} | {busiest} |"
        )
    if not stats:
        lines.append("| (no jobs) | | | | | | | | | | |")
    return "\n".join(lines) + "\n"


def get(url, token):
    req = urllib.request.Request(url, headers={
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    })
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.load(r)


def fetch_jobs(repo, since, token, workers=8):
    """Every job, all attempts, of runs created since `since`. A job is
    created no earlier than its run, so this misses none queued in the
    window."""
    runs = []
    created = urllib.parse.quote(f">={since:%Y-%m-%dT%H:%M:%SZ}")
    page = 1
    while True:
        d = get(f"{API}/repos/{repo}/actions/runs?created={created}&per_page=100&page={page}", token)
        batch = d.get("workflow_runs", [])
        runs.extend(batch)
        if len(batch) < 100:
            break
        page += 1

    def run_jobs(run):
        out, jpage = [], 1
        while True:
            jd = get(f"{API}/repos/{repo}/actions/runs/{run['id']}/jobs?filter=all&per_page=100&page={jpage}", token)
            out.extend(jd.get("jobs", []))
            if len(jd.get("jobs", [])) < 100:
                return out
            jpage += 1

    with ThreadPoolExecutor(max_workers=workers) as pool:
        return [j for js in pool.map(run_jobs, runs) for j in js]


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", "decover-tech/kosha"))
    ap.add_argument("--hours", type=float, default=24.0, help="window length, ending now")
    ap.add_argument("--json", help="also write the stats here")
    args = ap.parse_args(argv)
    token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    if not token:
        sys.exit("GITHUB_TOKEN is not set")

    until = datetime.now(timezone.utc)
    since = until - timedelta(hours=args.hours)
    stats = summarize(fetch_jobs(args.repo, since, token), since, until)
    md = render(stats, since, until)
    print(md)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a") as f:
            f.write(md)
    if args.json:
        with open(args.json, "w") as f:
            json.dump({"since": since.isoformat(), "until": until.isoformat(), "labels": stats}, f, indent=2)


if __name__ == "__main__":
    main()
