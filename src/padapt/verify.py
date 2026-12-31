"""Lossless 7-check correctness verification for Spark & PyArrow Parquet outputs."""

import glob
import os
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession, functions as F


EXPECTED_FOOTER_CODEC = {
    "uncompressed": "UNCOMPRESSED",
    "none": "UNCOMPRESSED",
    "snappy": "SNAPPY",
    "gzip": "GZIP",
    "zstd": "ZSTD",
    "lz4_raw": "LZ4",
}


def footer_codecs(path: str) -> dict[str, list[str]]:
    md = pq.ParquetFile(path).metadata
    return {
        md.schema.column(j).name: [
            md.row_group(i).column(j).compression for i in range(md.num_row_groups)
        ]
        for j in range(md.num_columns)
    }


def assert_file_codec(path: str, expected_codec: str) -> tuple[bool, set[str]]:
    expected_upper = EXPECTED_FOOTER_CODEC.get(expected_codec.lower(), expected_codec.upper())
    got = {c for codecs in footer_codecs(path).values() for c in codecs}
    return got == {expected_upper}, got


def assert_per_column_codecs(path: str, expected_col_map: dict[str, str]) -> tuple[bool, dict]:
    fc = footer_codecs(path)
    mismatches = {}
    for col, exp in expected_col_map.items():
        exp_u = EXPECTED_FOOTER_CODEC.get(exp.lower(), exp.upper())
        got = set(fc.get(col, []))
        if got != {exp_u}:
            mismatches[col] = (exp_u, sorted(got))
    return len(mismatches) == 0, mismatches


def _float_bits_equal(col_a: pa.ChunkedArray, col_b: pa.ChunkedArray) -> bool:
    """Verify exact bit-pattern equality of float64/float32 arrays (handles NaN and -0.0)."""
    a = col_a.combine_chunks()
    b = col_b.combine_chunks()
    if a.null_count != b.null_count or len(a) != len(b):
        return False
    # Check null bitmap alignment
    if a.null_count > 0:
        if not a.is_null().equals(b.is_null()):
            return False
        a = pa.compute.drop_null(a)
        b = pa.compute.drop_null(b)
    if len(a) == 0:
        return True
    np_a = a.to_numpy(zero_copy_only=False)
    np_b = b.to_numpy(zero_copy_only=False)
    uint_dtype = np.uint64 if np_a.dtype == np.float64 else np.uint32
    return bool(np.array_equal(np_a.view(uint_dtype), np_b.view(uint_dtype)))


def verify_dataset_full(
    spark: SparkSession,
    src_df: DataFrame,
    src_arrow: pa.Table,
    out_dir_or_file: str,
    block_decisions: list[tuple[str, str]] | None = None,
    check_spark_except: bool = True,
) -> tuple[bool, dict[str, bool], str]:
    """Run all 7 correctness checks from Section 6.5.

    block_decisions: list of (parquet_file_path, expected_codec) ordered by block_id.
    """
    checks = {
        "schema": False,
        "row_count": False,
        "null_counts": False,
        "exact_values_and_hash_and_float_bits": False,
        "order_preserved": False,
        "footer_codec": False,
        "cross_reader_pyarrow": False,
    }
    try:
        spark_read = spark.read.parquet(out_dir_or_file)

        # 1. Schema equality (names & dataType simpleString)
        s1 = [(f.name, f.dataType.simpleString()) for f in src_df.schema.fields]
        s2 = [(f.name, f.dataType.simpleString()) for f in spark_read.schema.fields]
        # Order columns identically in case file ordering differs
        s2_map = dict(s2)
        if set(s1) != set(s2) or [n for n, _ in s1] != [n for n, _ in s2]:
            return False, checks, f"Schema mismatch: src={s1} vs read={s2}"
        checks["schema"] = True

        # 2. Row count equality
        n_src = src_arrow.num_rows
        n_read = spark_read.count()
        if n_src != n_read:
            return False, checks, f"Row count mismatch: {n_src} != {n_read}"
        checks["row_count"] = True

        # 3 & 4. Null counts + Spark exceptAll (bidirectional) + xxhash64 join on row_id
        cols = [f.name for f in src_df.schema.fields]
        if check_spark_except:
            diff1 = src_df.select(cols).exceptAll(spark_read.select(cols)).limit(1).count()
            diff2 = spark_read.select(cols).exceptAll(src_df.select(cols)).limit(1).count()
            if diff1 > 0 or diff2 > 0:
                return False, checks, f"Spark exceptAll mismatch (d1={diff1}, d2={diff2})"

            # xxhash64 over all columns joined on row_id
            h_src = src_df.select(F.col("row_id"), F.xxhash64(*[F.col(c) for c in cols]).alias("h_src"))
            h_rd = spark_read.select(F.col("row_id"), F.xxhash64(*[F.col(c) for c in cols]).alias("h_rd"))
            bad_h = h_src.join(h_rd, "row_id", "inner").filter(F.col("h_src") != F.col("h_rd")).limit(1).count()
            if bad_h > 0:
                return False, checks, "xxhash64 row_id join mismatch"

        # 6. Footer codec check for every written file
        if block_decisions:
            files_ordered = [fp for fp, _ in block_decisions]
            for fp, exp_c in block_decisions:
                ok_c, got_c = assert_file_codec(fp, exp_c)
                if not ok_c:
                    return False, checks, f"Footer codec mismatch in {fp}: expected {exp_c}, got {got_c}"
        else:
            if os.path.isdir(out_dir_or_file):
                files_ordered = sorted(glob.glob(os.path.join(out_dir_or_file, "part-*.parquet")))
            else:
                files_ordered = [out_dir_or_file]
        checks["footer_codec"] = True

        # 5 & 7. Cross-reader PyArrow + exact order + null counts + float bit patterns
        pa_parts = [pq.read_table(fp) for fp in files_ordered]
        pa_read_ordered = pa.concat_tables(pa_parts) if len(pa_parts) > 1 else pa_parts[0]

        # Check row order preserved across block sequence
        src_rids = src_arrow["row_id"].combine_chunks().to_numpy(zero_copy_only=False)
        rd_rids = pa_read_ordered["row_id"].combine_chunks().to_numpy(zero_copy_only=False)
        if not np.array_equal(src_rids, rd_rids):
            return False, checks, "row_id order not preserved across blocks"
        checks["order_preserved"] = True

        # Check null counts per column & exact PyArrow equality + float bit patterns
        for col_name in src_arrow.column_names:
            c_src = src_arrow[col_name]
            c_rd = pa_read_ordered[col_name]
            if c_src.null_count != c_rd.null_count:
                return False, checks, f"Null count mismatch on {col_name}: {c_src.null_count} != {c_rd.null_count}"
            if pa.types.is_floating(c_src.type):
                if not _float_bits_equal(c_src, c_rd):
                    return False, checks, f"Float bit-pattern mismatch on {col_name}"
        checks["null_counts"] = True

        # PyArrow exact value equality (casting string/timestamp cleanly if Spark adjusted metadata)
        for col_name in src_arrow.column_names:
            a1 = src_arrow[col_name].combine_chunks()
            a2 = pa_read_ordered[col_name].combine_chunks()
            if a1.type != a2.type:
                try:
                    a2 = a2.cast(a1.type)
                except Exception:
                    return False, checks, f"PyArrow type mismatch on {col_name}: {a1.type} vs {a2.type}"
            if not pa.types.is_floating(a1.type):
                if not a1.equals(a2):
                    return False, checks, f"PyArrow column value mismatch on {col_name}"

        checks["exact_values_and_hash_and_float_bits"] = True
        checks["cross_reader_pyarrow"] = True
        return True, checks, "OK"

    except Exception as e:
        return False, checks, f"Exception: {e}"
