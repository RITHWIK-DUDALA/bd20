#!/usr/bin/env python3
"""Exploratory PyArrow Column-Oracle analysis (Granularity comparison: per-column vs Block-A)."""

import os
import sys
import tempfile
import shutil
import yaml
import pandas as pd
import pyarrow.parquet as pq

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(REPO, "src"))

from padapt.pyarrow_explore import run_column_oracle_pyarrow


def main():
    with open(os.path.join(REPO, "configs", "experiment.yaml"), encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    codecs = cfg["codec_grid"]
    targets = [
        "mixed_table",
        "regime_shift_text",
        "concatenated_sources",
        "homogeneous_control",
        "tpch_lineitem",
        "nyc_taxi",
    ]

    res_dir = os.path.join(REPO, "results")
    os.makedirs(res_dir, exist_ok=True)
    tmp_dir = tempfile.mkdtemp(prefix="padapt_pa_exp_")

    all_col_rows = []
    all_summaries = []

    try:
        for ds_name in targets:
            path = os.path.join(REPO, "data", f"{ds_name}.parquet")
            tbl = pq.read_table(path)
            # Also exclude row_id from column-oracle test? Keep exact table parity for apples-to-apples comparison
            col_rows, summary = run_column_oracle_pyarrow(tbl, ds_name, tmp_dir, codecs, ref_codec="snappy")
            all_col_rows.extend(col_rows)
            all_summaries.append(summary)
            print(
                f"[{ds_name}] snappy={summary['fixed_snappy_bytes']:,} "
                f"zstd={summary['fixed_zstd_bytes']:,} "
                f"col_oracle_sp={summary['col_oracle_storage_bytes']:,} "
                f"col_oracle_bal={summary['col_oracle_balanced_bytes']:,}",
                flush=True,
            )
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

    pd.DataFrame(all_col_rows).to_csv(os.path.join(res_dir, "pyarrow_per_column_costs.csv"), index=False)
    pd.DataFrame(all_summaries).to_csv(os.path.join(res_dir, "pyarrow_column_oracle.csv"), index=False)
    print("Saved pyarrow_per_column_costs.csv and pyarrow_column_oracle.csv")


if __name__ == "__main__":
    main()
