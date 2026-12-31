#!/usr/bin/env python3
"""T2.1-T2.3: Generate all synthetic & real datasets, compute SHA-256 manifests, and plot block entropy profiles."""

import csv
import os
import sys
import time
import yaml
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pyarrow as pa
import pyarrow.parquet as pq

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(REPO, "src"))

from padapt.datasets import (
    generate_synthetic,
    build_real_tpch_lineitem,
    build_real_nyc_taxi,
    save_canonical_parquet,
    table_sha256,
)
from padapt.profiler import profile_block_table


def plot_block_entropy(name: str, tbl: pa.Table, block_rows: int, fig_path: str):
    n = tbl.num_rows
    b_ids = []
    mean_h = []
    max_h = []
    mean_rr = []
    for b, start in enumerate(range(0, n, block_rows)):
        length = min(block_rows, n - start)
        blk = tbl.slice(start, length)
        _, summary, _ = profile_block_table(blk, frac=0.05, n_slices=5)
        b_ids.append(b)
        mean_h.append(summary["mean_entropy_bits"])
        max_h.append(summary["max_entropy_bits"])
        mean_rr.append(summary["mean_run_ratio"])

    fig, ax1 = plt.subplots(figsize=(7.5, 3.6), dpi=200)
    ax1.plot(b_ids, mean_h, marker="o", linewidth=1.8, label="Mean Column Entropy (bits)", color="#1f4e79")
    ax1.plot(b_ids, max_h, marker="s", linestyle="--", linewidth=1.4, label="Max Column Entropy (bits)", color="#c55a11")
    ax1.set_xlabel(f"Block Index (B = {block_rows:,} rows/block)")
    ax1.set_ylabel("Shannon Entropy (bits)")
    ax1.grid(True, linestyle=":", alpha=0.5)

    ax2 = ax1.twinx()
    ax2.plot(b_ids, mean_rr, marker="^", linestyle="-.", linewidth=1.2, label="Mean Run Ratio", color="#38761d")
    ax2.set_ylabel("Mean Run Ratio (runs / n)")
    ax2.set_ylim(-0.05, 1.05)

    lines1, labels1 = ax1.get_legend_handles_labels()
    lines2, labels2 = ax2.get_legend_handles_labels()
    fig.legend(
        lines1 + lines2,
        labels1 + labels2,
        loc="upper center",
        bbox_to_anchor=(0.5, 0.94),
        ncol=3,
        fontsize=8,
        frameon=True,
    )
    fig.suptitle(f"Block Entropy & Run-Ratio Profile: {name}", y=0.99, fontsize=11)
    fig.tight_layout(rect=[0.0, 0.0, 1.0, 0.87])
    fig.savefig(fig_path, dpi=200)
    plt.close(fig)


def main():
    with open(os.path.join(REPO, "configs", "experiment.yaml"), encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    base_seed = int(cfg["seed"])
    n_col = int(cfg["rows_coltype"])
    n_main = int(cfg["rows_main"])

    data_dir = os.path.join(REPO, "data")
    fig_dir = os.path.join(REPO, "figures")
    os.makedirs(data_dir, exist_ok=True)
    os.makedirs(fig_dir, exist_ok=True)
    os.makedirs(os.path.join(REPO, "results"), exist_ok=True)

    manifest_rows = []
    all_specs = []
    for idx, name in enumerate(cfg["coltype_datasets"]):
        all_specs.append((name, "coltype", n_col, base_seed + idx * 100))
    for idx, name in enumerate(cfg["main_datasets"]):
        if name in ("tpch_lineitem", "nyc_taxi"):
            all_specs.append((name, "real", 0, base_seed))
        else:
            all_specs.append((name, "main", n_main, base_seed + 1000 + idx * 100))

    for name, group, nrows, seed in all_specs:
        t0 = time.perf_counter()
        if name == "tpch_lineitem":
            tbl, source = build_real_tpch_lineitem(os.path.join(data_dir, "raw"), sf=0.5)
        elif name == "nyc_taxi":
            tbl, source = build_real_nyc_taxi(os.path.join(data_dir, "raw", "yellow_tripdata_2024-01.parquet"))
        else:
            tbl = generate_synthetic(name, nrows, seed)
            source = f"synthetic:{group}:seed={seed}"

        out_path = os.path.join(data_dir, f"{name}.parquet")
        save_canonical_parquet(tbl, out_path, row_group_size=100_000)
        sha = table_sha256(tbl)
        dtypes_str = ";".join(f"{fld.name}:{fld.type}" for fld in tbl.schema)

        manifest_rows.append({
            "dataset": name,
            "group": group,
            "rows": tbl.num_rows,
            "columns": tbl.num_columns,
            "dtypes": dtypes_str,
            "arrow_bytes": tbl.nbytes,
            "parquet_uncompressed_bytes": os.path.getsize(out_path),
            "sha256": sha,
            "source": source,
            "seed": seed,
        })
        elapsed = time.perf_counter() - t0
        print(f"[{name}] rows={tbl.num_rows:,} cols={tbl.num_columns} arrow_MB={tbl.nbytes/1e6:.1f} sha={sha[:12]} ({elapsed:.2f}s)")

        # Plot block entropy profiles for non-stationary, control & real datasets (plus mixed_table)
        if group in ("main", "real") or name == "mixed_table":
            plot_block_entropy(name, tbl, block_rows=100_000, fig_path=os.path.join(fig_dir, f"F_block_entropy_{name}.png"))

    out_csv = os.path.join(REPO, "results", "datasets.csv")
    with open(out_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(manifest_rows[0].keys()))
        w.writeheader()
        w.writerows(manifest_rows)
    print("Wrote manifest:", out_csv)


if __name__ == "__main__":
    main()
