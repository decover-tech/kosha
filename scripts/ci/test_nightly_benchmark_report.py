#!/usr/bin/env python3
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock
import urllib.error

from nightly_benchmark_report import post_message, render


EVENT = {
    "repository": {"full_name": "decover-tech/kosha"},
    "workflow_run": {"id": 123, "conclusion": "success", "head_sha": "a" * 40, "run_attempt": 2},
}


class ReportTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def write(self, path, data):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(data))

    def phase(self):
        return dict(p50_ms=2, p90_ms=5, p99_ms=9, requests=100, errors=0)

    def test_complete_report_distinguishes_suites_and_excludes_metadata(self):
        self.write("bm25/warm_nocache.json", self.phase())
        self.write("vector/warm_nocache.json", self.phase())
        self.write("vector/recall.json", dict(mean_recall_at_k=.96, sample_size=500, k=10))
        self.write("meta.json", {"sensitive_metadata": "not in message"})
        text, incomplete = render(EVENT, self.root)
        self.assertFalse(incomplete)
        self.assertIn("bm25/warm_nocache", text)
        self.assertIn("vector/warm_nocache", text)
        self.assertIn("2.0/5.0/9.0 ms", text)
        self.assertIn("0.960", text)
        self.assertIn("attempt 2", text)
        self.assertNotIn("not in message", text)

    def test_success_with_only_one_suite_is_reported_as_incomplete(self):
        self.write("bm25/warm_nocache.json", self.phase())
        self.write("vector/recall.json", dict(mean_recall_at_k=.96, sample_size=500, k=10))
        text, incomplete = render(EVENT, self.root)
        self.assertTrue(incomplete)
        self.assertIn("vector latency results unavailable", text)

    def test_failed_cancelled_and_timed_out_runs_report_without_artifacts(self):
        for conclusion in ["failure", "cancelled", "timed_out"]:
            with self.subTest(conclusion=conclusion):
                event = {**EVENT, "workflow_run": {**EVENT["workflow_run"], "conclusion": conclusion}}
                text, incomplete = render(event, self.root, "failure")
                self.assertIn(conclusion.upper(), text)
                self.assertIn("artifact unavailable", text)
                self.assertIn("may be retained", text)
                self.assertTrue(incomplete)

    def test_invalid_metrics_and_json_do_not_suppress_notification(self):
        self.write("phase.json", {**self.phase(), "p99_ms": float("nan")})
        self.write("recall.json", {"mean_recall_at_k": 1.5, "sample_size": 1})
        (self.root / "broken.json").write_text("{")
        text, incomplete = render(EVENT, self.root)
        self.assertTrue(incomplete)
        self.assertIn("Invalid phase metrics", text)
        self.assertIn("Unreadable result", text)
        self.assertIn("Invalid recall", text)

    def test_artifact_names_cannot_inject_slack_mentions(self):
        self.write("<!channel>.json", self.phase())
        text, _ = render(EVENT, self.root)
        self.assertNotIn("<!channel>", text)
        self.assertIn("&lt;!channel&gt;", text)

    def test_phase_output_is_bounded(self):
        for index in range(30):
            self.write(f"phase-{index}.json", self.phase())
        text, _ = render(EVENT, self.root)
        self.assertIn("14 more phases", text)
        self.assertLess(len(text), 4000)

    def test_slack_api_rejection_and_ambiguous_delivery_fail(self):
        for response in [b'{"ok":false,"error":"invalid_auth"}', b'[]', b'{"ok":"false"}']:
            with self.subTest(response=response), self.assertRaises(RuntimeError):
                post_message("test-secret", "C123", "report", opener=Mock(return_value=io.BytesIO(response)))
        opener = Mock(side_effect=urllib.error.URLError("unconfirmed delivery"))
        with self.assertRaises(RuntimeError):
            post_message("test-secret", "C123", "report", opener=opener)
        self.assertEqual(opener.call_count, 1)

    def test_rate_limit_retries_and_payload_targets_channel(self):
        error = urllib.error.HTTPError("https://slack.com/api/chat.postMessage", 429, "limited", {"Retry-After": "2"}, None)
        opener = Mock(side_effect=[error, io.BytesIO(b'{"ok":true}')])
        sleep = Mock()
        post_message("test-secret", "C0CJ2BB735H", "report", opener=opener, sleep=sleep)
        sleep.assert_called_once_with(2)
        request = opener.call_args.args[0]
        self.assertEqual(json.loads(request.data)["channel"], "C0CJ2BB735H")
        self.assertEqual(request.headers["Authorization"], "Bearer test-secret")


if __name__ == "__main__":
    unittest.main()
