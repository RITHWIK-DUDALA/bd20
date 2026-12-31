"""Block-A Spark native Parquet writer and live contiguous block profiler."""

import glob
import os
import shutil
import time
import pyarrow as pa
from pyspark.sql import DataFrame, SparkSession, functions as F

from .bench import PerfScope, SparkCpuTracker, py_cpu_time_s
from .profiler import profile_block_table


def profile_block_spark(
    df: DataFrame,
    lo: int,
    hi: int,
    frac: float = 0.05,
    slices: int = 5,
) -> tuple[list[dict], dict, float, float]:
    """Contiguous sampling directly from Spark DataFrame inside [lo, hi).

    Returns (per_col_features, block_summary, profile_wall_s, profile_py_cpu_s).
    """
    t0 = time.perf_counter()
    c0 = py_cpu_time_s()

    n = hi - lo
    if frac >= 1.0 or n <= 1000:
        cond = (F.col("row_id") >= lo) & (F.col("row_id") < hi)
    else:
        slices = max(1, min(slices, n))
        total_take = max(1, int(round(n * frac)))
        per = max(1, total_take // slices)
        step = max(1, n // slices)
        cond = None
        for s in range(slices):
            a = lo + s * step
            b = min(hi, a + per)
            c = (F.col("row_id") >= a) & (F.col("row_id") < b)
            cond = c if cond is None else (cond | c)

    pdf = df.filter(cond).orderBy("row_id").toPandas()
    sample_tbl = pa.Table.from_pandas(pdf, preserve_index=False)
    # Normalize any large_string / int differences
    per_col, summary, _ = profile_block_table(sample_tbl, frac=1.0, n_slices=1)

    wall = time.perf_counter() - t0
    py_cpu = py_cpu_time_s() - c0
    summary["profile_time_s"] = wall
    return per_col, summary, wall, py_cpu


def write_block_spark(
    blk_df: DataFrame,
    codec: str,
    out_dir: str,
    block_id: int,
    tracker: SparkCpuTracker | None = None,
    zstd_level: int | None = None,
) -> tuple[str, int, float, float]:
    """Write a single Spark DataFrame block using Spark's native Parquet writer.

    Returns (final_parquet_path, size_bytes, write_wall_s, write_cpu_s).
    """
    tmp = os.path.join(out_dir, f"_tmp_blk{block_id:05d}")
    if os.path.exists(tmp):
        shutil.rmtree(tmp)

    with PerfScope(tracker) as ps:
        writer = blk_df.coalesce(1).write.mode("overwrite").option("compression", codec)
        if codec == "zstd" and zstd_level is not None:
            writer = writer.option("parquet.compression.codec.zstd.level", str(zstd_level))
        writer.parquet(tmp)

    parts = glob.glob(os.path.join(tmp, "part-*.parquet"))
    if len(parts) != 1:
        raise RuntimeError(f"Expected 1 part file in {tmp}, got {parts}")

    suffix = f"{codec}_l{zstd_level}" if (codec == "zstd" and zstd_level is not None) else codec
    final = os.path.join(out_dir, f"part-blk{block_id:05d}-{suffix}.parquet")
    shutil.move(parts[0], final)
    shutil.rmtree(tmp)
    sz = os.path.getsize(final)
    return final, sz, ps.wall_s, ps.total_cpu_s


def read_parquet_spark(
    spark: SparkSession,
    path: str,
    tracker: SparkCpuTracker | None = None,
    col_name: str | None = None,
) -> tuple[int, float, float]:
    """Force full materialization/decompression of a Parquet file or directory in Spark."""
    with PerfScope(tracker) as ps:
        rdf = spark.read.parquet(path)
        if col_name is not None:
            rdf = rdf.select(col_name)
        # Materialize all values (bit_xor never overflows under Spark 4.x ANSI mode)
        cols = rdf.columns
        cnt = rdf.select(F.xxhash64(*[F.col(c) for c in cols]).alias("h")).agg(F.count("h"), F.bit_xor("h")).collect()[0][0]
    return int(cnt), ps.wall_s, ps.total_cpu_s
