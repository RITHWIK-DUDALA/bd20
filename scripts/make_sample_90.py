#!/usr/bin/env python3
"""Generate a deterministic 90-row x 90-column synthetic sample dataset (Parquet + CSV)."""

import os
import sys
import numpy as np
import pyarrow as pa
import pyarrow.csv as pcsv
import pyarrow.parquet as pq

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(REPO, "src"))

from padapt.datasets import random_ascii_strings, table_sha256


def build_sample_90x90(seed: int = 20261220) -> pa.Table:
    rng = np.random.default_rng(seed)
    n = 90
    cols: dict[str, pa.Array] = {}

    # 3 base metadata/time columns
    cols["row_id"] = pa.array(np.arange(n, dtype=np.int64), type=pa.int64())
    cols["regime_tag"] = pa.array(
        ["repetitive_low"] * 30 + ["mixed_medium"] * 30 + ["random_high"] * 30,
        type=pa.string(),
    )
    cols["ts"] = pa.array(
        1_700_000_000_000_000 + np.arange(n, dtype=np.int64) * 1_000_000,
        type=pa.timestamp("us"),
    )

    # 17 log/payload string columns (low -> medium -> high-entropy ASCII85)
    for k in range(1, 18):
        part_low = [f"SVC=auth-{k:02d} STATUS=200 MSG=heartbeat_ok"] * 30
        part_mid = [f"SVC=api-{k:02d}-{i % 4} CODE={200 if i % 5 else 503} LAT={10 + i % 7}" for i in range(30)]
        part_high = random_ascii_strings(rng, 30, length=48).to_pylist()
        cols[f"log_msg_{k:02d}"] = pa.array(part_low + part_mid + part_high, type=pa.string())

    # 17 categorical string columns
    for k in range(1, 18):
        part_low = [f"TIER_{k % 3}"] * 30
        part_mid = [f"CAT_{k:02d}_{i % 5:02d}" for i in range(30)]
        part_high = random_ascii_strings(rng, 30, length=24).to_pylist()
        cols[f"cat_{k:02d}"] = pa.array(part_low + part_mid + part_high, type=pa.string())

    # 18 int64 columns
    for k in range(1, 19):
        arr = np.concatenate([
            np.full(30, 100 + k, dtype=np.int64),
            np.repeat(np.arange(k, k + 10, dtype=np.int64), 3),
            rng.integers(np.iinfo(np.int64).min, np.iinfo(np.int64).max, size=30, dtype=np.int64, endpoint=True),
        ])
        cols[f"int_{k:02d}"] = pa.array(arr, type=pa.int64())

    # 18 float64 columns
    for k in range(1, 19):
        arr = np.concatenate([
            np.full(30, float(k) * 2.5, dtype=np.float64),
            np.round(50.0 + k + 10.0 * np.sin(np.linspace(0, 3 * np.pi, 30)), 3),
            rng.uniform(-1e9, 1e9, size=30).astype(np.float64),
        ])
        cols[f"flt_{k:02d}"] = pa.array(arr, type=pa.float64())

    # 17 telemetry/random string columns (total = 3 + 17 + 17 + 18 + 18 + 17 = 90 columns)
    for k in range(1, 18):
        part_low = [f"OK_{k:02d}"] * 30
        part_mid = [f"T_{k:02d}_{i % 8}" for i in range(30)]
        part_high = random_ascii_strings(rng, 30, length=64).to_pylist()
        cols[f"telemetry_{k:02d}"] = pa.array(part_low + part_mid + part_high, type=pa.string())

    tbl = pa.table(cols)
    assert tbl.num_rows == 90 and tbl.num_columns == 90, f"Expected 90x90, got {tbl.num_rows}x{tbl.num_columns}"
    return tbl


def main():
    out_dir = os.path.join(REPO, "sample_data")
    os.makedirs(out_dir, exist_ok=True)
    tbl = build_sample_90x90()
    pq_path = os.path.join(out_dir, "sample_90_rows.parquet")
    csv_path = os.path.join(out_dir, "sample_90_rows.csv")
    pq.write_table(tbl, pq_path, compression="none")
    pcsv.write_csv(tbl, csv_path)
    print(f"Wrote {pq_path} ({tbl.num_rows} rows x {tbl.num_columns} cols, sha256={table_sha256(tbl)[:12]})")
    print(f"Wrote {csv_path}")


if __name__ == "__main__":
    main()
