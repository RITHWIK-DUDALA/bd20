"""Exploratory PyArrow per-column compression oracle and zstd compression-level analysis."""

import os
import time
import pyarrow as pa
import pyarrow.parquet as pq
from .bench import py_cpu_time_s


PA_CODEC_MAP = {
    "uncompressed": "none",
    "snappy": "snappy",
    "gzip": "gzip",
    "zstd": "zstd",
    "lz4_raw": "lz4",
}


def run_column_oracle_pyarrow(
    tbl: pa.Table,
    dataset_name: str,
    out_dir: str,
    codecs: list[str],
    ref_codec: str = "snappy",
) -> tuple[list[dict], dict]:
    """Measure every single column under every codec in PyArrow and compute Column-Oracle vs Fixed."""
    os.makedirs(out_dir, exist_ok=True)
    col_rows = []
    best_per_col_storage = {}
    best_per_col_balanced = {}

    # 1. Measure each column standalone
    for col_name in tbl.column_names:
        sub = tbl.select([col_name])
        metrics = {}
        for c in codecs:
            pa_c = PA_CODEC_MAP[c]
            fpath = os.path.join(out_dir, f"{dataset_name}_{col_name}_{c}.parquet")
            c0 = py_cpu_time_s()
            t0 = time.perf_counter()
            pq.write_table(sub, fpath, compression=pa_c, row_group_size=100_000)
            w_wall = time.perf_counter() - t0
            w_cpu = max(py_cpu_time_s() - c0, 1e-6)

            c1 = py_cpu_time_s()
            t1 = time.perf_counter()
            rt = pq.read_table(fpath)
            assert rt.num_rows == sub.num_rows
            r_wall = time.perf_counter() - t1
            r_cpu = max(py_cpu_time_s() - c1, 1e-6)
            sz = os.path.getsize(fpath)
            os.remove(fpath)

            metrics[c] = {
                "size": sz,
                "w_wall": w_wall,
                "w_cpu": w_cpu,
                "r_wall": r_wall,
                "r_cpu": r_cpu,
            }
            col_rows.append({
                "dataset": dataset_name,
                "column": col_name,
                "codec": c,
                "size_bytes": sz,
                "write_wall_s": w_wall,
                "write_cpu_s": w_cpu,
                "read_wall_s": r_wall,
                "read_cpu_s": r_cpu,
            })

        ref = metrics[ref_codec]
        best_sp = min(
            codecs,
            key=lambda c: metrics[c]["size"] / ref["size"] + 0.05 * metrics[c]["w_cpu"] / ref["w_cpu"] + 0.05 * metrics[c]["r_cpu"] / ref["r_cpu"],
        )
        best_bal = min(
            codecs,
            key=lambda c: metrics[c]["size"] / ref["size"] + 0.25 * metrics[c]["w_cpu"] / ref["w_cpu"] + 0.50 * metrics[c]["r_cpu"] / ref["r_cpu"],
        )
        best_per_col_storage[col_name] = best_sp
        best_per_col_balanced[col_name] = best_bal

    # 2. Write multi-column table with PyArrow fixed codecs vs column-oracle dicts
    summary = {"dataset": dataset_name, "rows": tbl.num_rows, "cols": tbl.num_columns}
    for label, comp_arg in (
        [(f"fixed_{c}", PA_CODEC_MAP[c]) for c in codecs]
        + [
            ("col_oracle_storage", {col: PA_CODEC_MAP[c] for col, c in best_per_col_storage.items()}),
            ("col_oracle_balanced", {col: PA_CODEC_MAP[c] for col, c in best_per_col_balanced.items()}),
        ]
    ):
        fpath = os.path.join(out_dir, f"{dataset_name}_{label}.parquet")
        c0 = py_cpu_time_s()
        t0 = time.perf_counter()
        pq.write_table(tbl, fpath, compression=comp_arg, row_group_size=100_000)
        w_wall = time.perf_counter() - t0
        w_cpu = py_cpu_time_s() - c0

        c1 = py_cpu_time_s()
        t1 = time.perf_counter()
        rt = pq.read_table(fpath)
        assert rt.equals(tbl)
        r_wall = time.perf_counter() - t1
        r_cpu = py_cpu_time_s() - c1
        sz = os.path.getsize(fpath)
        os.remove(fpath)
        summary[f"{label}_bytes"] = sz
        summary[f"{label}_w_wall"] = w_wall
        summary[f"{label}_r_wall"] = r_wall
        summary[f"{label}_w_cpu"] = w_cpu
        summary[f"{label}_r_cpu"] = r_cpu

    summary["col_oracle_storage_map"] = str(best_per_col_storage)
    summary["col_oracle_balanced_map"] = str(best_per_col_balanced)
    return col_rows, summary
