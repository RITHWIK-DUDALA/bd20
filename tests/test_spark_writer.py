"""Integration test for Block-A adaptive Spark writer + 7-check lossless verification."""

import os
import shutil
import sys
import tempfile
import unittest
import pyarrow as pa
import pyarrow.parquet as pq

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(REPO, "src"))

from padapt.bench import get_spark_session
from padapt.datasets import generate_synthetic
from padapt.spark_writer import profile_block_spark, write_block_spark
from padapt.verify import verify_dataset_full


class TestSparkWriter(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark_session(app_name="padapt-test-writer", master="local[2]", driver_memory="2g")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_mixed_codec_block_write_and_verify(self):
        tmp = tempfile.mkdtemp(prefix="tsw_")
        try:
            tbl = generate_synthetic("mixed_table", 1000, 20261204)
            src_fp = os.path.join(tmp, "src.parquet")
            pq.write_table(tbl, src_fp, compression="none")
            src_df = self.spark.read.parquet(src_fp)

            out_dir = os.path.join(tmp, "out")
            os.makedirs(out_dir, exist_ok=True)

            # Block 0 -> snappy, Block 1 -> zstd
            decisions = []
            for b_id, (lo, hi, codec) in enumerate([(0, 500, "snappy"), (500, 1000, "zstd")]):
                _, summary, _, _ = profile_block_spark(src_df, lo, hi, frac=0.10, slices=2)
                self.assertIn("mean_entropy_bits", summary)
                blk_df = src_df.filter((src_df["row_id"] >= lo) & (src_df["row_id"] < hi))
                fpath, sz, _, _ = write_block_spark(blk_df, codec, out_dir, b_id)
                self.assertGreater(sz, 0)
                decisions.append((fpath, codec))

            ok, checks, msg = verify_dataset_full(
                self.spark, src_df, tbl, out_dir, block_decisions=decisions, check_spark_except=True
            )
            self.assertTrue(ok, msg=f"{msg} | checks={checks}")
            self.assertTrue(all(checks.values()), msg=str(checks))
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
