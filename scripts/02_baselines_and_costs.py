#!/usr/bin/env python3
"""Phase 3 (T3.1-T3.3, T3.5): Bulk baselines, per-block cost table, layout-controlled fixed baselines, and feature extraction."""

import argparse
import csv
import glob
import os
import shutil
import sys
import tempfile
import time
import yaml

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pyspark

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(REPO, "src"))

from padapt.bench import (
    PerfScope,
    SparkCpuTracker,
    check_drop_caches_available,
    get_spark_session,
    git_commit_hash,
    try_drop_caches,
)
from padapt.profiler import profile_block_table
from padapt.spark_writer import read_parquet_spark, write_block_spark
from padapt.verify import verify_dataset_full


def append_csv(path: str, rows: list[dict]):
    if not rows:
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    exists = os.path.exists(path) and os.path.getsize(path) > 0
    with open(path, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        if not exists:
            w.writeheader()
        w.writerows(rows)


def dir_size_and_files(d: str) -> tuple[int, int]:
    files = glob.glob(os.path.join(d, "part-*.parquet"))
    return sum(os.path.getsize(fp) for fp in files), len(files)


def stage_blocks(tbl: pa.Table, block_rows: int, stage_dir: str) -> list[tuple[int, int, int, str]]:
    os.makedirs(stage_dir, exist_ok=True)
    n = tbl.num_rows
    blocks = []
    for b, start in enumerate(range(0, n, block_rows)):
        length = min(block_rows, n - start)
        sub = tbl.slice(start, length)
        fp = os.path.join(stage_dir, f"src_blk{b:05d}.parquet")
        pq.write_table(sub, fp, compression="none")
        blocks.append((b, start, start + length, fp))
    return blocks


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--datasets", nargs="*", default=None, help="Subset of datasets to run")
    parser.add_argument("--skip-bulk", action="store_true")
    parser.add_argument("--skip-cost", action="store_true")
    parser.add_argument("--skip-layout", action="store_true")
    parser.add_argument("--skip-features", action="store_true")
    parser.add_argument("--reset", action="store_true", help="Clear existing Phase 3 CSVs before running")
    args = parser.parse_args()

    with open(os.path.join(REPO, "configs", "experiment.yaml"), encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    codecs = cfg["codec_grid"]
    coltype_ds = list(cfg["coltype_datasets"])
    main_ds = list(cfg["main_datasets"])
    all_ds = coltype_ds + main_ds
    if args.datasets:
        all_ds = [d for d in all_ds if d in args.datasets]

    res_dir = os.path.join(REPO, "results")
    os.makedirs(res_dir, exist_ok=True)
    bulk_csv = os.path.join(res_dir, "baseline_bulk.csv")
    cost_csv = os.path.join(res_dir, "cost_table.csv")
    layout_csv = os.path.join(res_dir, "baseline_layout.csv")
    feat_csv = os.path.join(res_dir, "features.csv")
    fail_csv = os.path.join(res_dir, "failures.csv")

    if args.reset:
        for p in (bulk_csv, cost_csv, layout_csv, feat_csv):
            if os.path.exists(p):
                os.remove(p)

    commit = git_commit_hash(REPO)
    versions = f"pyspark={pyspark.__version__};pyarrow={pa.__version__}"
    drop_ok = check_drop_caches_available()
    print(f"Starting Phase 3 | commit={commit} | drop_caches={drop_ok} | datasets={all_ds}", flush=True)

    spark = get_spark_session(
        app_name="padapt-phase3",
        master=cfg["spark"]["master"],
        driver_memory=cfg["spark"]["driver_memory"],
        arrow_enabled=cfg["spark"]["arrow_enabled"],
    )
    tracker = SparkCpuTracker(spark)
    tmp_root = tempfile.mkdtemp(prefix="padapt_p3_")

    try:
        # Warm up Spark JVM once
        _ = spark.range(1000).count()

        for ds_name in all_ds:
            ds_t0 = time.perf_counter()
            is_main = ds_name in main_ds
            src_path = os.path.join(REPO, "data", f"{ds_name}.parquet")
            src_arrow = pq.read_table(src_path)
            src_df = spark.read.parquet(src_path)
            cols = [c for c in src_arrow.column_names if c != "row_id"]
            probe_col = cols[0] if cols else "row_id"

            # ----- T3.1 Bulk fixed-codec baseline -----
            if not args.skip_bulk:
                n_rep = int(cfg["repeats"])
                n_warm = int(cfg["warmup"])
                bulk_rows = []
                for codec in codecs:
                    for rep in range(-n_warm, n_rep):
                        run_id = f"bulk_{ds_name}_{codec}_r{rep}"
                        out_d = os.path.join(tmp_root, "bulk_out", f"{ds_name}_{codec}_{rep}")
                        if os.path.exists(out_d):
                            shutil.rmtree(out_d)

                        with PerfScope(tracker) as ws:
                            src_df.write.mode("overwrite").option("compression", codec).parquet(out_d)

                        sz, n_files = dir_size_and_files(out_d)
                        cache_state = try_drop_caches(drop_ok)
                        _, r_wall, r_cpu = read_parquet_spark(spark, out_d, tracker=tracker)
                        _, r1_wall, r1_cpu = read_parquet_spark(spark, out_d, tracker=tracker, col_name=probe_col)

                        # Full verification on run 0
                        ok = True
                        if rep == 0:
                            part_files = sorted(glob.glob(os.path.join(out_d, "part-*.parquet")))
                            rd_df = spark.read.parquet(out_d)
                            c1 = src_df.exceptAll(rd_df).limit(1).count()
                            c2 = rd_df.exceptAll(src_df).limit(1).count()
                            footers_ok = all(
                                pq.ParquetFile(fp).metadata.row_group(0).column(0).compression
                                == ("LZ4" if codec == "lz4_raw" else codec.upper())
                                for fp in part_files
                            )
                            ok = (c1 == 0 and c2 == 0 and footers_ok and rd_df.count() == src_arrow.num_rows)
                            if not ok:
                                append_csv(fail_csv, [{"run_id": run_id, "stage": "bulk", "error": "verify_failed", "details": f"c1={c1},c2={c2},footers={footers_ok}"}])

                        shutil.rmtree(out_d, ignore_errors=True)
                        if rep >= 0:
                            bulk_rows.append({
                                "run_id": run_id,
                                "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                "git_commit": commit,
                                "dataset": ds_name,
                                "rows": src_arrow.num_rows,
                                "codec": codec,
                                "total_size_bytes": sz,
                                "n_files": n_files,
                                "write_wall_s": ws.wall_s,
                                "write_cpu_s": ws.total_cpu_s,
                                "read_wall_s": r_wall,
                                "read_cpu_s": r_cpu,
                                "read_col_wall_s": r1_wall,
                                "read_col_cpu_s": r1_cpu,
                                "cache_state": cache_state,
                                "verify_ok": ok,
                                "versions": versions,
                            })
                append_csv(bulk_csv, bulk_rows)
                print(f"  [{ds_name}] T3.1 bulk done ({len(bulk_rows)} rows)", flush=True)

            # Block sizes for this dataset
            b_list = cfg["block_rows"] if is_main else cfg["block_rows_coltype"]

            for B in b_list:
                stage_dir = os.path.join(tmp_root, f"stage_{ds_name}_{B}")
                blocks = stage_blocks(src_arrow, B, stage_dir)

                # ----- T3.5 Feature extraction at 1%, 5%, 10%, 100% -----
                if not args.skip_features:
                    feat_rows = []
                    for b_id, lo, hi, blk_fp in blocks:
                        blk_tbl = pq.read_table(blk_fp)
                        for sfrac in cfg["sample_sensitivity_fractions"]:
                            per_col, summary, p_time = profile_block_table(
                                blk_tbl, frac=float(sfrac), n_slices=int(cfg["sample_slices"])
                            )
                            for cf in per_col:
                                feat_rows.append({
                                    "dataset": ds_name,
                                    "block_rows": B,
                                    "block_id": b_id,
                                    "column": cf["column"],
                                    "sample_fraction": sfrac,
                                    "type": cf["type"],
                                    "null_ratio": cf["null_ratio"],
                                    "distinct_ratio": cf["distinct_ratio"],
                                    "run_ratio": cf["run_ratio"],
                                    "sortedness": cf["sortedness"],
                                    "avg_len": cf["avg_len"],
                                    "entropy_bits": cf["entropy_bits"],
                                    "entropy_norm": cf["entropy_norm"],
                                    "delta_entropy": cf["delta_entropy"],
                                    "byte_entropy_bits": cf["byte_entropy_bits"],
                                    "profile_time_s": p_time,
                                })
                    append_csv(feat_csv, feat_rows)

                # ----- T3.2 Per-block cost table (Spark native writer) -----
                if not args.skip_cost:
                    cost_rows = []
                    # 1 rep for coltype (stable sizes, fast feature join), 2 reps for main blocks (B=100k/500k/1M)
                    cost_reps = 1 if not is_main else 2
                    for b_id, lo, hi, blk_fp in blocks:
                        blk_df = spark.read.parquet(blk_fp).cache()
                        blk_df.count()
                        blk_out_dir = os.path.join(tmp_root, f"cost_blk_{ds_name}_{B}_{b_id}")
                        os.makedirs(blk_out_dir, exist_ok=True)
                        for codec in codecs:
                            for r_idx in range(cost_reps):
                                run_id = f"cost_{ds_name}_{B}_b{b_id}_{codec}_r{r_idx}"
                                fpath, sz, w_wall, w_cpu = write_block_spark(
                                    blk_df, codec, blk_out_dir, b_id, tracker=tracker
                                )
                                cache_state = try_drop_caches(drop_ok)
                                cnt, r_wall, r_cpu = read_parquet_spark(spark, fpath, tracker=tracker)
                                ok = (cnt == (hi - lo))
                                if r_idx == 0:
                                    fc = pq.ParquetFile(fpath).metadata.row_group(0).column(0).compression
                                    exp_fc = "LZ4" if codec == "lz4_raw" else codec.upper()
                                    if fc != exp_fc:
                                        ok = False
                                os.remove(fpath)
                                cost_rows.append({
                                    "dataset": ds_name,
                                    "block_rows": B,
                                    "block_id": b_id,
                                    "codec": codec,
                                    "writer": "spark",
                                    "size_bytes": sz,
                                    "write_wall_s": w_wall,
                                    "write_cpu_s": w_cpu,
                                    "read_wall_s": r_wall,
                                    "read_cpu_s": r_cpu,
                                    "run_id": run_id,
                                    "cache_state": cache_state,
                                    "ok": ok,
                                })
                        shutil.rmtree(blk_out_dir, ignore_errors=True)
                        blk_df.unpersist()
                    append_csv(cost_csv, cost_rows)
                    print(f"  [{ds_name} B={B}] T3.2 cost_table done ({len(cost_rows)} rows)", flush=True)

                # ----- T3.3 Layout-controlled fixed baselines (main + real datasets) -----
                if not args.skip_layout and is_main:
                    layout_rows = []
                    # Phase 3 layout control: 1 warmup + 2 measured repeats (full 1+5 layout vs adaptive E2E runs side-by-side in Phase 5 T5.3)
                    n_rep_l = 2
                    for codec in codecs:
                        for rep in range(-1, n_rep_l):
                            run_id = f"layout_{ds_name}_{B}_{codec}_r{rep}"
                            lay_dir = os.path.join(tmp_root, f"lay_{ds_name}_{B}_{codec}_{rep}")
                            os.makedirs(lay_dir, exist_ok=True)
                            tot_sz = 0
                            tot_w_wall = 0.0
                            tot_w_cpu = 0.0
                            written_pairs = []
                            for b_id, lo, hi, blk_fp in blocks:
                                blk_df = spark.read.parquet(blk_fp)
                                fpath, sz, ww, wc = write_block_spark(
                                    blk_df, codec, lay_dir, b_id, tracker=tracker
                                )
                                tot_sz += sz
                                tot_w_wall += ww
                                tot_w_cpu += wc
                                written_pairs.append((fpath, codec))

                            cache_state = try_drop_caches(drop_ok)
                            _, r_wall, r_cpu = read_parquet_spark(spark, lay_dir, tracker=tracker)
                            _, r1_wall, r1_cpu = read_parquet_spark(spark, lay_dir, tracker=tracker, col_name=probe_col)

                            ok = True
                            if rep == 0:
                                ok, _, msg = verify_dataset_full(
                                    spark, src_df, src_arrow, lay_dir, block_decisions=written_pairs, check_spark_except=True
                                )
                                if not ok:
                                    append_csv(fail_csv, [{"run_id": run_id, "stage": "layout", "error": "verify_failed", "details": msg}])

                            shutil.rmtree(lay_dir, ignore_errors=True)
                            if rep >= 0:
                                layout_rows.append({
                                    "run_id": run_id,
                                    "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                    "git_commit": commit,
                                    "dataset": ds_name,
                                    "block_rows": B,
                                    "codec": codec,
                                    "total_size_bytes": tot_sz,
                                    "n_files": len(blocks),
                                    "write_wall_s": tot_w_wall,
                                    "write_cpu_s": tot_w_cpu,
                                    "read_wall_s": r_wall,
                                    "read_cpu_s": r_cpu,
                                    "read_col_wall_s": r1_wall,
                                    "read_col_cpu_s": r1_cpu,
                                    "cache_state": cache_state,
                                    "verify_ok": ok,
                                    "versions": versions,
                                })
                    append_csv(layout_csv, layout_rows)
                    print(f"  [{ds_name} B={B}] T3.3 baseline_layout done ({len(layout_rows)} rows)", flush=True)

                shutil.rmtree(stage_dir, ignore_errors=True)

            print(f"[{ds_name}] Finished in {time.perf_counter() - ds_t0:.1f}s", flush=True)

    finally:
        shutil.rmtree(tmp_root, ignore_errors=True)
        spark.stop()


if __name__ == "__main__":
    main()
