"""Contiguous block sampling and multi-column feature aggregation."""

import time
import numpy as np
import pyarrow as pa
from .entropy import profile_column


def slice_contiguous_sample(table: pa.Table, frac: float = 0.05, n_slices: int = 5) -> pa.Table:
    """Take `n_slices` equal contiguous slices across `table` (preserving row order)."""
    n = table.num_rows
    if frac >= 1.0 or n <= 1000:
        return table
    n_slices = max(1, min(n_slices, n))
    total_take = max(1, int(round(n * frac)))
    per_slice = max(1, total_take // n_slices)
    step = max(1, n // n_slices)
    chunks = []
    for s in range(n_slices):
        start = s * step
        length = min(per_slice, n - start)
        if length > 0:
            chunks.append(table.slice(start, length))
    if not chunks:
        return table.slice(0, min(n, total_take))
    return pa.concat_tables(chunks)


def profile_block_table(
    block_table: pa.Table,
    frac: float = 0.05,
    n_slices: int = 5,
    exclude_cols: tuple[str, ...] = ("row_id",),
) -> tuple[list[dict], dict, float]:
    """Profile an Arrow block table using a contiguous sample.

    Returns (per_col_features, block_summary_features, profile_time_s).
    """
    t0 = time.perf_counter()
    sample = slice_contiguous_sample(block_table, frac=frac, n_slices=n_slices)

    per_col = []
    content_cols = []
    for field in sample.schema:
        col_feat = profile_column(sample[field.name], field.name, field.type)
        per_col.append(col_feat)
        if field.name not in exclude_cols:
            content_cols.append(col_feat)

    if not content_cols:
        content_cols = per_col

    summary = aggregate_block_features(content_cols, sample.num_rows)
    elapsed = time.perf_counter() - t0
    summary["profile_time_s"] = elapsed
    return per_col, summary, elapsed


def aggregate_block_features(col_feats: list[dict], n_sampled: int) -> dict:
    """Aggregate column-level features into a fixed-length block feature vector."""
    n_cols = len(col_feats)
    keys = [
        "null_ratio",
        "distinct_ratio",
        "run_ratio",
        "sortedness",
        "avg_len",
        "entropy_bits",
        "entropy_norm",
        "delta_entropy",
        "byte_entropy_bits",
    ]
    out: dict[str, float] = {"n_cols": float(n_cols), "n_rows_sampled": float(n_sampled)}

    for k in keys:
        vals = np.array([float(c[k]) for c in col_feats], dtype=np.float64)
        out[f"mean_{k}"] = float(np.mean(vals))
        out[f"min_{k}"] = float(np.min(vals))
        out[f"max_{k}"] = float(np.max(vals))
        out[f"std_{k}"] = float(np.std(vals))

    # Type composition fractions
    types = [c["type"] for c in col_feats]
    out["frac_string"] = float(sum(t == "string" for t in types) / n_cols)
    out["frac_int"] = float(sum(t == "int" for t in types) / n_cols)
    out["frac_float"] = float(sum(t == "float" for t in types) / n_cols)
    out["frac_timestamp"] = float(sum(t == "timestamp" for t in types) / n_cols)
    return out


BLOCK_FEATURE_COLS = [
    "n_cols",
    "mean_null_ratio", "max_null_ratio",
    "mean_distinct_ratio", "min_distinct_ratio", "max_distinct_ratio",
    "mean_run_ratio", "min_run_ratio", "max_run_ratio",
    "mean_sortedness", "min_sortedness", "max_sortedness",
    "mean_avg_len", "max_avg_len",
    "mean_entropy_bits", "min_entropy_bits", "max_entropy_bits", "std_entropy_bits",
    "mean_entropy_norm", "min_entropy_norm", "max_entropy_norm",
    "mean_delta_entropy", "max_delta_entropy",
    "mean_byte_entropy_bits", "max_byte_entropy_bits",
    "frac_string", "frac_int", "frac_float", "frac_timestamp",
]

ENTROPY_ONLY_FEATURE_COLS = [
    "mean_entropy_bits", "min_entropy_bits", "max_entropy_bits", "std_entropy_bits",
    "mean_entropy_norm", "min_entropy_norm", "max_entropy_norm",
    "mean_byte_entropy_bits", "max_byte_entropy_bits",
]


def build_block_feature_matrix(feat_df, sample_fraction: float = 0.05, exclude_cols: tuple[str, ...] = ("row_id",)):
    """Reconstruct exact block-level feature rows from per-column `features.csv`."""
    import pandas as pd

    sub = feat_df[
        (feat_df["sample_fraction"].sub(sample_fraction).abs() < 1e-6)
        & (~feat_df["column"].isin(exclude_cols))
    ].copy()

    rows = []
    for (ds, B, bid), grp in sub.groupby(["dataset", "block_rows", "block_id"], sort=True):
        col_dicts = grp.to_dict("records")
        summary = aggregate_block_features(col_dicts, n_sampled=int(B * sample_fraction))
        summary["dataset"] = ds
        summary["block_rows"] = int(B)
        summary["block_id"] = int(bid)
        summary["profile_time_s"] = float(grp["profile_time_s"].iloc[0])
        rows.append(summary)
    return pd.DataFrame(rows)
