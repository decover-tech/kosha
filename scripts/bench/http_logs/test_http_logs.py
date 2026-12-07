#!/usr/bin/env python3
"""Unit tests for the #701 http_logs benchmark harness."""

from __future__ import annotations

import bz2
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "bm25_scale"))
import bench_gate  # noqa: E402
import http_logs_spec as spec  # noqa: E402


class HttpLogsSpecTests(unittest.TestCase):
    def test_synthetic_events_cover_all_windows(self) -> None:
        anchor = spec.DEFAULT_ANCHOR_EPOCH_MS
        events = list(spec.generate_synthetic_events(docs=5000, days=30, seed=701, anchor_epoch_ms=anchor))
        self.assertEqual(len(events), 5000)

        in_15m = sum(1 for e in events if anchor - 15 * 60 * 1000 <= e["_ts_ms"] < anchor)
        in_24h = sum(1 for e in events if anchor - 24 * 3600 * 1000 <= e["_ts_ms"] < anchor)
        in_7d = sum(1 for e in events if anchor - 7 * 86_400 * 1000 <= e["_ts_ms"] < anchor)
        self.assertGreater(in_15m, 0)
        self.assertGreater(in_24h, in_15m)
        self.assertGreater(in_7d, in_24h)

    def test_normalize_epoch_seconds_and_iso_timestamps(self) -> None:
        # OpenSearch Benchmark http_logs uses epoch seconds (1998 logs).
        rec = spec.normalize_http_log_record(
            {
                "@timestamp": 893964617,
                "clientip": "40.135.0.0",
                "request": "GET /images/hm_bg.jpg HTTP/1.0",
                "status": 200,
                "size": 24736,
            },
            seq=0,
        )
        self.assertEqual(rec["@timestamp"], "1998-04-30T19:30:17.000Z")
        self.assertEqual(rec["method"], "GET")
        self.assertEqual(rec["status"], 200)

        rec_iso = spec.normalize_http_log_record(
            {
                "@timestamp": "2026-12-01T12:34:56.789Z",
                "clientip": "10.0.0.1",
                "request": "POST /api/v1/search HTTP/1.1",
                "status": 500,
                "size": 512,
            },
            seq=1,
        )
        self.assertEqual(rec_iso["@timestamp"], "2026-12-01T12:34:56.789Z")
        self.assertEqual(rec_iso["method"], "POST")

    def test_iter_corpus_files_reads_bz2_and_prefers_decompressed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            p = root / "documents-181998.json.bz2"
            rows = [
                {"@timestamp": 893964617, "clientip": "1.2.3.4", "request": "GET /a HTTP/1.1", "status": 200, "size": 10},
                {"@timestamp": 893964618, "clientip": "1.2.3.5", "request": "GET /b HTTP/1.1", "status": 404, "size": 20},
            ]
            with bz2.open(p, "wt", encoding="utf-8") as fh:
                for row in rows:
                    fh.write(json.dumps(row) + "\n")
            loaded = list(spec.iter_corpus_files(root))
            self.assertEqual(len(loaded), 2)
            self.assertEqual(loaded[0]["status"], 200)
            self.assertEqual(loaded[1]["status"], 404)

            # When plain .json exists alongside .json.bz2, prefer the plain file.
            plain = root / "documents-181998.json"
            plain.write_text("\n".join(json.dumps(r) for r in rows) + "\n")
            files = spec.list_corpus_files(root)
            self.assertEqual(files, [plain])

    def test_lucene_index_uses_kosha_standard_and_auto_id_bulk(self) -> None:
        body = spec.lucene_index_body(shards=8)
        self.assertIn(spec.KOSHA_STANDARD_ANALYZER, body["settings"]["analysis"]["analyzer"])
        self.assertEqual(body["mappings"]["properties"]["request"]["analyzer"], spec.KOSHA_STANDARD_ANALYZER)

        ev = list(spec.generate_synthetic_events(docs=1, days=1))[0]
        ndjson_auto = spec.to_lucene_bulk_ndjson([ev], "http-logs")
        action_auto = json.loads(ndjson_auto.splitlines()[0])
        self.assertNotIn("_id", action_auto["index"])

        ndjson_id = spec.to_lucene_bulk_ndjson([ev], "http-logs", include_id=True)
        action_id = json.loads(ndjson_id.splitlines()[0])
        self.assertEqual(action_id["index"]["_id"], ev["id"])

    def test_dashboard_queries_cover_all_required_families(self) -> None:
        queries = spec.dashboard_queries(spec.DEFAULT_ANCHOR_EPOCH_MS)
        names = {q["name"] for q in queries}
        self.assertEqual(
            names,
            {
                "recent_status_15m",
                "recent_status_24h",
                "recent_status_7d",
                "date_hist_terms_15m",
                "date_hist_terms_24h",
                "date_hist_terms_7d",
                "size_percentiles_24h",
                "request_text_search_24h",
            },
        )
        for q in queries:
            self.assertIn("kosha", q)
            self.assertIn("lucene", q)
            self.assertTrue(q["kosha"]["exact_total_hits"])
            self.assertTrue(q["lucene"]["track_total_hits"])

    def test_parity_gate_catches_zero_hits_cold_and_mismatches(self) -> None:
        good_k = {
            "engine": "kosha",
            "queries_cold": {"q1": {"total_hits": 42, "errors": 0}},
            "queries_warm": {"q1": {"total_hits": 42, "errors": 0}},
            "queries": {"q1": {"total_hits": 42, "errors": 0}},
        }
        good_os = {
            "engine": "opensearch",
            "queries_cold": {"q1": {"total_hits": 42, "errors": 0}},
            "queries_warm": {"q1": {"total_hits": 42, "errors": 0}},
            "queries": {"q1": {"total_hits": 42, "errors": 0}},
        }
        self.assertEqual(spec.check_hit_parity({"kosha": good_k, "opensearch": good_os}), [])

        zero = {
            "engine": "kosha",
            "queries_cold": {"q1": {"total_hits": 0, "errors": 0}},
            "queries_warm": {"q1": {"total_hits": 42, "errors": 0}},
        }
        errs = spec.check_hit_parity({"kosha": zero})
        self.assertTrue(any("silent zero hits" in e for e in errs))
        self.assertTrue(any("cold vs warm" in e for e in errs))

        mismatch = {
            "engine": "opensearch",
            "queries_cold": {"q1": {"total_hits": 41, "errors": 0}},
            "queries_warm": {"q1": {"total_hits": 41, "errors": 0}},
        }
        errs = spec.check_hit_parity({"kosha": good_k, "opensearch": mismatch})
        self.assertTrue(any("parity mismatch on cold/q1" in e for e in errs))
        self.assertTrue(any("parity mismatch on warm/q1" in e for e in errs))

    def test_bench_gate_validates_http_logs_reports(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            hl = Path(tmp) / "http_logs"
            hl.mkdir()
            good = {
                "engine": "kosha",
                "parity_errors": [],
                "queries_cold": {"q1": {"p50_ms": 12.0, "total_hits": 10, "errors": 0}},
                "queries_warm": {"q1": {"p50_ms": 2.0, "total_hits": 10, "errors": 0}},
            }
            (hl / "kosha.json").write_text(json.dumps(good))
            name, problems = bench_gate.check_phase(hl / "kosha.json", 0.0)
            self.assertEqual(name, "http_logs/kosha")
            self.assertEqual(problems, [])

            bad = dict(good, parity_errors=["parity mismatch on warm/q1"])
            (hl / "kosha.json").write_text(json.dumps(bad))
            _, problems = bench_gate.check_phase(hl / "kosha.json", 0.0)
            self.assertEqual(len(problems), 1)

    def test_markdown_report_and_cost_estimates(self) -> None:
        kosha_cost = spec.estimate_monthly_storage_cost_usd("kosha", spec.BYTES_PER_GB)
        os_cost = spec.estimate_monthly_storage_cost_usd("opensearch", spec.BYTES_PER_GB)
        self.assertAlmostEqual(kosha_cost, 0.023, places=6)
        self.assertAlmostEqual(os_cost, 0.08, places=6)

        md = spec.format_markdown_report(
            [
                {
                    "engine": "kosha",
                    "ingest": {
                        "docs": 100000,
                        "events_per_sec": 25000.0,
                        "batch_p50_ms": 12.3,
                        "batch_p99_ms": 45.6,
                        "writer_cpu_pct_mean": 180.5,
                        "writer_cpu_pct_max": 310.0,
                        "writer_rss_bytes_max": 512 * 1024 * 1024,
                    },
                    "time_to_searchable": {"p50_ms": 5.0, "p99_ms": 18.0},
                    "storage": {"bytes": 50 * 1024 * 1024, "est_monthly_usd": 0.00112},
                    "queries_warm": {
                        "recent_status_15m": {
                            "p50_ms": 2.1,
                            "p90_ms": 4.2,
                            "p99_ms": 8.5,
                            "total_hits": 120,
                            "server_timings": {
                                "segments_pruned_max": 29,
                                "s3_bytes_mean": 0,
                                "score_p50_ms": 1.2,
                            },
                        }
                    },
                }
            ]
        )
        self.assertIn("recent_status_15m", md)
        self.assertIn("pruned=29", md)
        self.assertIn("Slowest queries", md)

    def test_post_batch_supports_kosha_bulk_and_native_append_only(self) -> None:
        from unittest import mock
        import run_http_logs as runner

        ev = list(spec.generate_synthetic_events(docs=2, days=1))
        fake_resp = mock.MagicMock()
        fake_resp.status_code = 200
        fake_resp.json.return_value = {"errors": False, "items": [{"index": {"status": 201}}]}
        fake_session = mock.MagicMock()
        fake_session.post.return_value = fake_resp

        with mock.patch.object(runner, "_thread_session", return_value=fake_session):
            runner.post_batch("kosha", "http://127.0.0.1:8080", "http-logs", "sk-test", ev, 30.0, kosha_ingest="bulk")
            call_bulk = fake_session.post.call_args
            self.assertEqual(call_bulk.args[0], "http://127.0.0.1:8080/_bulk")
            self.assertEqual(call_bulk.kwargs["headers"]["Authorization"], "Bearer sk-test")
            self.assertEqual(call_bulk.kwargs["headers"]["Content-Type"], "application/x-ndjson")
            self.assertNotIn("_id", call_bulk.kwargs["data"].decode("utf-8"))

            runner.post_batch("kosha", "http://127.0.0.1:8080", "http-logs", "sk-test", ev, 30.0, kosha_ingest="native")
            call_native = fake_session.post.call_args
            self.assertEqual(call_native.args[0], "http://127.0.0.1:8080/v1/namespaces/http-logs/documents")
            body = json.loads(call_native.kwargs["data"].decode("utf-8"))
            self.assertTrue(body["append_only"])
            self.assertEqual(len(body["documents"]), 2)


if __name__ == "__main__":
    unittest.main()
