#!/usr/bin/env python3
"""Unit tests for the local Kosha vs Chroma benchmark helpers."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import bench_chroma as bc


class BenchChromaTest(unittest.TestCase):
    def test_generate_dataset_deterministic_and_normalized(self) -> None:
        a = bc.generate_dataset(n_docs=200, n_queries=10, dim=32, seed=42)
        b = bc.generate_dataset(n_docs=200, n_queries=10, dim=32, seed=42)
        self.assertEqual(a[0], b[0])
        self.assertEqual(a[2], b[2])
        self.assertEqual(a[4], b[4])
        np.testing.assert_array_equal(a[1], b[1])
        np.testing.assert_array_equal(a[3], b[3])

        norms = np.linalg.norm(a[1], axis=1)
        np.testing.assert_allclose(norms, 1.0, atol=1e-5)

    def test_exact_topk_and_filters(self) -> None:
        doc_ids, doc_vecs, doc_meta, query_vecs, query_filters = bc.generate_dataset(
            n_docs=300, n_queries=10, dim=16, seed=7
        )
        eq_mask, comp_mask = bc.build_filter_masks(doc_meta, query_filters)
        truth_unfilt = bc.exact_topk(doc_ids, doc_vecs, query_vecs, k=5)
        truth_eq = bc.exact_topk(doc_ids, doc_vecs, query_vecs, k=5, mask=eq_mask)
        truth_comp = bc.exact_topk(doc_ids, doc_vecs, query_vecs, k=5, mask=comp_mask)

        meta_by_id = dict(zip(doc_ids, doc_meta))
        for qi, qf in enumerate(query_filters):
            self.assertEqual(len(truth_unfilt[qi]), 5)
            for did in truth_eq[qi]:
                self.assertEqual(meta_by_id[did]["category"], qf["category"])
            for did in truth_comp[qi]:
                self.assertEqual(meta_by_id[did]["category"], qf["category"])
                self.assertGreaterEqual(meta_by_id[did]["year"], qf["min_year"])

    def test_recall_summary(self) -> None:
        truth = [["d0", "d1", "d2", "d3"], ["d4", "d5", "d6", "d7"]]
        observed = [["d0", "d1", "d9", "d8"], ["d5", "d4", "d6", "d7"]]
        s = bc.recall_summary(observed, truth, k=4)
        self.assertAlmostEqual(s["recall_at_k_mean"], 0.75)
        self.assertAlmostEqual(s["top1_match_rate"], 0.5)
        self.assertEqual(s["zero_hit_queries"], 0)


if __name__ == "__main__":
    unittest.main()
