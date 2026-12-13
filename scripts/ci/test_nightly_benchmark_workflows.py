#!/usr/bin/env python3
"""Contract checks for the automated benchmark entrypoint (requires PyYAML)."""
from pathlib import Path
import unittest
import yaml

ROOT = Path(__file__).resolve().parents[2]


def workflow(name):
    # BaseLoader preserves the GitHub `on` key (YAML 1.1 treats it as boolean).
    return yaml.load((ROOT / ".github/workflows" / name).read_text(), Loader=yaml.BaseLoader)


class WorkflowTests(unittest.TestCase):
    def test_reusable_input_defaults_match_existing_manual_interface(self):
        events = workflow("benchmark.yml")["on"]
        manual, reusable = events["workflow_dispatch"]["inputs"], events["workflow_call"]["inputs"]
        self.assertEqual(set(manual), set(reusable))
        for name, spec in manual.items():
            with self.subTest(name=name):
                self.assertEqual(spec.get("default", ""), reusable[name]["default"])
                self.assertEqual("boolean" if spec.get("type") == "boolean" else "string", reusable[name]["type"])

    def test_nightly_is_fixed_noninteractive_and_shares_benchmark_lock(self):
        nightly = workflow("nightly-benchmark.yml")
        self.assertEqual(nightly["on"]["schedule"], [{"cron": "0 8 * * *"}])
        self.assertFalse(nightly["on"]["workflow_dispatch"])
        job = nightly["jobs"]["benchmark"]
        self.assertEqual(job["uses"], "./.github/workflows/benchmark.yml")
        self.assertEqual(job["with"]["suite"], "both")
        self.assertEqual(job["with"]["mode"], "restore")
        self.assertEqual(job["with"]["keep_vm"], "false")
        self.assertEqual(job["with"]["run_recall_check"], "true")
        self.assertNotIn("concurrency", nightly) # The callee exclusively owns this lock.
        self.assertEqual(workflow("benchmark.yml")["concurrency"]["group"], "bench-vm")

    def test_completion_report_is_trusted_and_handles_missing_artifacts(self):
        report = workflow("nightly-benchmark-report.yml")
        self.assertEqual(report["on"]["workflow_run"]["types"], ["completed"])
        job = report["jobs"]["report"]
        self.assertIn("head_repository.full_name == github.repository", job["if"])
        self.assertIn("head_branch == github.event.repository.default_branch", job["if"])
        checkout, download, notify = job["steps"]
        self.assertEqual(checkout["with"]["ref"], "${{ github.event.repository.default_branch }}")
        self.assertEqual(download["with"]["run-id"], "${{ github.event.workflow_run.id }}")
        self.assertEqual(download["continue-on-error"], "true")
        self.assertEqual(notify["env"]["SLACK_CHANNEL_ID"], "C0CJ2BB735H")


if __name__ == "__main__":
    unittest.main()
