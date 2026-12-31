"""Unit tests for dataset determinism, row_id continuity, and schema invariants."""

import os
import sys
import unittest

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(REPO, "src"))

from padapt.datasets import generate_synthetic, table_sha256


class TestDatasets(unittest.TestCase):
    NAMES = [
        "repetitive_text",
        "low_card_category",
        "high_card_text",
        "repetitive_int",
        "sequential_int",
        "random_float",
        "timeseries",
        "mixed_table",
        "regime_shift_text",
        "regime_shift_numeric",
        "concatenated_sources",
        "timeseries_bursty",
        "homogeneous_control",
    ]

    def test_determinism_and_row_id(self):
        n = 4000
        for idx, name in enumerate(self.NAMES):
            t1 = generate_synthetic(name, n, 20261204 + idx)
            t2 = generate_synthetic(name, n, 20261204 + idx)
            self.assertEqual(t1.num_rows, n, msg=name)
            self.assertEqual(table_sha256(t1), table_sha256(t2), msg=f"SHA mismatch on {name}")
            rids = t1["row_id"].to_pylist()
            self.assertEqual(rids, list(range(n)), msg=f"row_id discontinuity on {name}")


if __name__ == "__main__":
    unittest.main()
