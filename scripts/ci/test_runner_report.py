#!/usr/bin/env python3
"""Unit tests for runner_report.py (run: python3 scripts/ci/test_runner_report.py)."""

import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from runner_report import peak_concurrency, percentile, render, summarize  # noqa: E402

T0 = datetime(2026, 12, 8, 9, 0, tzinfo=timezone.utc)
SINCE = datetime(2026, 12, 8, 0, 0, tzinfo=timezone.utc)
UNTIL = datetime(2026, 12, 9, 0, 0, tzinfo=timezone.utc)


def ts(minutes):
    return (T0 + timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")


def job(label, created, started=None, completed=None, runner="r", conclusion="success", status="completed"):
    return {
        "labels": [label],
        "created_at": ts(created),
        "started_at": ts(started) if started is not None else None,
        "completed_at": ts(completed) if completed is not None else None,
        "runner_name": runner,
        "conclusion": conclusion,
        "status": status,
    }


class RunnerReportTest(unittest.TestCase):
    def test_percentile(self):
        self.assertIsNone(percentile([], 50))
        self.assertEqual(percentile([5], 90), 5)
        self.assertEqual(percentile([1, 2, 3, 4], 50), 2)
        self.assertEqual(percentile(list(range(1, 11)), 90), 9)

    def test_peak_concurrency(self):
        self.assertEqual(peak_concurrency([]), 0)
        self.assertEqual(peak_concurrency([(0, 10), (5, 15), (6, 7)]), 3)
        # Back to back is one at a time, not two.
        self.assertEqual(peak_concurrency([(0, 10), (10, 20)]), 1)

    def test_summarize_per_label(self):
        jobs = [
            job("tachyon-ubuntu-24.04-4x", 0, 1, 11),   # waited 1 min
            job("tachyon-ubuntu-24.04-4x", 0, 7, 17),   # waited 7 min: over 5
            job("tachyon-ubuntu-24.04-4x", 2, 3, 5),
            job("tachyon-ubuntu-24.04-4x", 4, runner="", conclusion="cancelled"),  # never started
            job("tachyon-ubuntu-24.04-4x", 5, runner="", conclusion=None, status="queued"),  # still queued
            job("tachyon-ubuntu-24.04-4x", 6, 6, 6, conclusion="skipped"),  # skipped: ignored
            job("blacksmith-4vcpu-ubuntu-2404", 0, 0, 30),
        ]
        jobs.append(dict(job("blacksmith-4vcpu-ubuntu-2404", 0, 1, 2), created_at="2026-12-07T23:59:00Z"))  # before window
        s = summarize(jobs, SINCE, UNTIL)
        t = s["tachyon-ubuntu-24.04-4x"]
        self.assertEqual(t["jobs"], 3)
        self.assertEqual(t["never_started"], 1)
        self.assertEqual(t["waited_over_5min"], 1)
        self.assertEqual(t["wait_max_s"], 420)
        self.assertEqual(t["wait_p50_s"], 60)
        self.assertEqual(t["run_p50_s"], 600)
        self.assertEqual(t["peak_concurrent"], 2)  # 1-11 overlaps 3-5, then 7-17
        self.assertEqual(t["busiest_hour_jobs"], 3)
        self.assertEqual(t["busiest_hour"], "2026-12-08 09:00Z")
        b = s["blacksmith-4vcpu-ubuntu-2404"]
        self.assertEqual(b["jobs"], 1)
        self.assertEqual(b["wait_max_s"], 0)

    def test_render(self):
        s = summarize([job("tachyon-ubuntu-24.04-4x", 0, 2, 12)], SINCE, UNTIL)
        md = render(s, SINCE, UNTIL)
        self.assertIn("| `tachyon-ubuntu-24.04-4x` | 1 | 2m00s |", md)
        self.assertIn("1 jobs at 2026-12-08 09:00Z", md)
        self.assertIn("(no jobs)", render({}, SINCE, UNTIL))


if __name__ == "__main__":
    unittest.main()
