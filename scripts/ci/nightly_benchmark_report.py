#!/usr/bin/env python3
"""Report one completed nightly benchmark to Slack; artifacts are data only."""
import argparse
import html
import json
import math
import os
from pathlib import Path
import sys
import time
import urllib.error
import urllib.request


MAX_JSON_BYTES = 16 * 1024 * 1024


def safe(value):
    return html.escape(str(value), quote=False).replace("`", "'").replace("\n", " ")[:100]


def number(value):
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value >= 0
    )


def render(event, results, artifact_outcome="success"):
    run = event["workflow_run"]
    conclusion = run.get("conclusion") or "unknown"
    repository = event["repository"]["full_name"]
    # Construct links from trusted repository/run identifiers, not artifact text.
    url = f"https://github.com/{repository}/actions/runs/{int(run['id'])}"
    attempt = int(run.get("run_attempt", 1))
    sha = safe(run.get("head_sha", "unknown")[:12])
    lines = [
        f"*Kosha nightly benchmark: {safe(conclusion.upper())}*",
        f"Commit `{sha}` · attempt {attempt} · <{url}|Run, logs and artifacts>",
        "BM25 + vector · snapshot restore · 8 QPS · 300s phases · IDs only",
    ]
    phases, recalls, warnings = [], [], []
    suites = set()
    if artifact_outcome != "success":
        warnings.append("Result artifact unavailable; see the run logs.")
    else:
        for path in sorted(Path(results).rglob("*.json"))[:200]:
            relative = path.relative_to(results).as_posix()
            if path.is_symlink() or path.stat().st_size > MAX_JSON_BYTES:
                warnings.append(f"Skipped oversized or linked result: {safe(relative)}")
                continue
            try:
                data = json.loads(path.read_text())
            except (OSError, UnicodeError, ValueError):
                warnings.append(f"Unreadable result: {safe(relative)}")
                continue
            if not isinstance(data, dict):
                continue
            if path.name == "recall.json":
                recall, sample = data.get("mean_recall_at_k"), data.get("sample_size")
                if number(recall) and recall <= 1 and number(sample) and sample > 0:
                    recalls.append(f"Vector recall@{safe(data.get('k', '?'))}: *{recall:.3f}* ({sample:g} queries)")
                else:
                    warnings.append("Invalid recall result.")
            elif all(key in data for key in ("p50_ms", "p90_ms", "p99_ms", "requests", "errors")):
                values = [data[key] for key in ("p50_ms", "p90_ms", "p99_ms", "requests", "errors")]
                if all(number(value) for value in values):
                    suites.add(path.relative_to(results).parts[0])
                    p50, p90, p99, requests, errors = values
                    phases.append(
                        f"{safe(relative.removesuffix('.json'))}: "
                        f"{p50:.1f}/{p90:.1f}/{p99:.1f} ms · {requests:g} requests · {errors:g} errors"
                    )
                else:
                    warnings.append(f"Invalid phase metrics: {safe(relative)}")
    if phases:
        lines += ["*Phase: p50/p90/p99*", *phases[:16]]
        if len(phases) > 16:
            lines.append(f"{len(phases) - 16} more phases in the artifacts.")
    else:
        warnings.append("No valid latency results available.")
    for suite in ("bm25", "vector"):
        if suite not in suites:
            warnings.append(f"{suite} latency results unavailable.")
    lines.extend(recalls[:2])
    if not recalls:
        warnings.append("Vector recall result unavailable.")
    if conclusion != "success":
        lines.append("Results may be partial. If execution failed before teardown, the benchmark VM may be retained; check the run logs.")
    lines.extend(f":warning: {warning}" for warning in warnings[:5])
    return "\n".join(lines), bool(warnings)


def post_message(token, channel, text, opener=urllib.request.urlopen, sleep=time.sleep):
    payload = json.dumps({"channel": channel, "text": text, "unfurl_links": False, "unfurl_media": False}).encode()
    request = urllib.request.Request(
        "https://slack.com/api/chat.postMessage", data=payload,
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json; charset=utf-8"},
    )
    for attempt in range(3):
        try:
            with opener(request, timeout=30) as response:
                result = json.load(response)
            if not isinstance(result, dict) or result.get("ok") is not True:
                raise RuntimeError("Slack rejected the message; check the bot scopes and channel membership.")
            return
        except urllib.error.HTTPError as error:
            if error.code == 429 and attempt < 2:
                try:
                    delay = float(error.headers.get("Retry-After", "1"))
                except ValueError:
                    delay = 1
                if not math.isfinite(delay) or not 0 <= delay <= 30:
                    raise RuntimeError("Slack rate limit exceeds the retry budget.") from None
                sleep(delay)
                continue
            # Never dump response bodies or headers containing credentials.
            raise RuntimeError(f"Slack HTTP request failed ({error.code}).") from None
        except (urllib.error.URLError, TimeoutError, ValueError):
            # Avoid blindly retrying an ambiguous delivery and duplicating alerts.
            raise RuntimeError("Slack delivery could not be confirmed; check the reporting job.") from None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, required=True)
    parser.add_argument("--event", type=Path, default=os.environ.get("GITHUB_EVENT_PATH"))
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if not args.event:
        parser.error("--event or GITHUB_EVENT_PATH is required")
    event = json.loads(args.event.read_text())
    text, incomplete = render(event, args.results, os.environ.get("ARTIFACT_OUTCOME", "success"))
    if args.dry_run:
        print(text)
        return 0
    token = os.environ.get("SLACK_BOT_TOKEN", "")
    if not token:
        raise RuntimeError("Configure the SLACK_BOT_TOKEN repository secret before Slack reporting can run.")
    channel = os.environ.get("SLACK_CHANNEL_ID", "")
    if not channel:
        raise RuntimeError("SLACK_CHANNEL_ID is required.")
    post_message(token, channel, text)
    # A green benchmark with a broken report must not silently look healthy.
    return int(incomplete and event["workflow_run"].get("conclusion") == "success")


if __name__ == "__main__":
    try:
        sys.exit(main())
    except RuntimeError as error:
        print(f"::error::{error}", file=sys.stderr)
        sys.exit(1)
