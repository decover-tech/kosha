"""Use only the deterministic fixture, never production inputs."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from packed import InvalidRun, validate
from snapshot import part

worker = Path(sys.argv.pop(1)).resolve()
tools = Path(__file__).resolve().parent


class PackedReplayTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "snapshot"
        self.queries = self.root.parent / "queries.jsonl"
        subprocess.run(
            [
                sys.executable,
                tools / "snapshot.py",
                "build",
                worker,
                self.root,
                "--shards",
                "3",
                "--blocks",
                "3",
                "--docs",
                "1281",
            ],
            check=True,
            capture_output=True,
        )

    def run_cases(self, cases, *extra):
        self.queries.write_text(cases)
        return subprocess.run(
            [
                sys.executable,
                tools / "packed.py",
                worker,
                self.root,
                self.queries,
                "--rounds",
                "2",
                *extra,
            ],
            capture_output=True,
            text=True,
        )

    def test_real_worker(self):
        cases = (tools / "packed-cases.jsonl").read_text()
        result = self.run_cases(cases)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(result.stderr)
        self.assertNotIn("contract", result.stdout)
        self.assertNotIn("s000-", result.stdout)
        report = json.loads(result.stdout)
        self.assertEqual(report["all"]["pairs"], 16)
        self.assertEqual(report["segments"], 9)
        self.assertGreater(report["column_bytes"], 0)
        self.assertGreater(report["all"]["packed_segments"], 0)
        self.assertIn("and-plain-capped-10k-plus", report["groups"])
        self.assertIn("and-plain-capped-under-10k", report["groups"])

    def test_unsupported_queries_cannot_silently_change(self):
        for q in [
            '{"text":"private","operator":"or","knn":{}}',
            '{"text":"private","operator":"or","operator":"and"}',
            '{"text":"private","operator":"or","filter":{"unknown":true}}',
            '{"text":"private","operator":"or"}',
        ]:
            failed = self.run_cases(q)
            self.assertNotEqual(failed.returncode, 0)
            self.assertFalse(failed.stdout)
            self.assertNotIn("private", failed.stderr)

    def test_tamper(self):
        with (part(self.root, 0) / "manifest.json").open("ab") as stream:
            stream.write(b" ")
        failed = self.run_cases('{"text":"contract","operator":"or"}')
        self.assertNotEqual(failed.returncode, 0)
        self.assertFalse(failed.stdout)

    def test_fail_closed(self):
        a = dict(cold_opens=0, built=0, elapsed_us=1, packed_segments=0)
        b = dict(a, packed_segments=1)
        pair = dict(equal=True, baseline=a, packed=b)
        validate(pair, True)
        for changed in [
            dict(equal=False),
            dict(baseline=dict(a, cold_opens=1)),
            dict(packed=dict(b, built=1)),
            dict(packed=dict(b, packed_segments=0)),
        ]:
            with self.assertRaises(InvalidRun):
                validate(dict(pair, **changed), True)


if __name__ == "__main__":
    unittest.main()
