"""Unit tests for lossless verification checks (footer codecs, NaN/-0.0 float bit patterns)."""

import os
import shutil
import tempfile
import unittest
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import sys

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(REPO, "src"))

from padapt.verify import _float_bits_equal, assert_file_codec, assert_per_column_codecs


class TestVerify(unittest.TestCase):
    def test_footer_codec_and_float_bits(self):
        tmp = tempfile.mkdtemp(prefix="tverify_")
        try:
            tbl = pa.table({
                "row_id": pa.array([0, 1, 2, 3], type=pa.int64()),
                "flt": pa.array([0.0, -0.0, float("nan"), 1.5], type=pa.float64()),
            })
            fp_z = os.path.join(tmp, "z.parquet")
            pq.write_table(tbl, fp_z, compression="zstd")
            ok_z, got_z = assert_file_codec(fp_z, "zstd")
            self.assertTrue(ok_z, msg=str(got_z))
            ok_bad, _ = assert_file_codec(fp_z, "snappy")
            self.assertFalse(ok_bad)

            fp_mix = os.path.join(tmp, "mix.parquet")
            pq.write_table(tbl, fp_mix, compression={"row_id": "snappy", "flt": "zstd"})
            ok_m, mm = assert_per_column_codecs(fp_mix, {"row_id": "snappy", "flt": "zstd"})
            self.assertTrue(ok_m, msg=str(mm))
            ok_mbad, _ = assert_per_column_codecs(fp_mix, {"row_id": "gzip", "flt": "zstd"})
            self.assertFalse(ok_mbad)

            rt = pq.read_table(fp_mix)
            self.assertTrue(_float_bits_equal(tbl["flt"], rt["flt"]))

            # Flip -0.0 to +0.0 -> bit check must detect difference
            flipped = pa.chunked_array([pa.array([0.0, 0.0, float("nan"), 1.5], type=pa.float64())])
            self.assertFalse(_float_bits_equal(tbl["flt"], flipped))
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
