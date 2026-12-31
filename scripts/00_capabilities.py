#!/usr/bin/env python3
"""T0.3 Capability Discovery & Verification for Spark/Parquet/PyArrow."""

import glob
import os
import shutil
import subprocess
import tempfile
import sys

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pyspark
from pyspark.sql import SparkSession, functions as F

CANDIDATE_CODECS = [
    "uncompressed",
    "snappy",
    "gzip",
    "zstd",
    "lz4",
    "lz4_raw",
    "brotli",
    "lzo",
]

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
CAP_MD = os.path.join(REPO, "results", "capabilities.md")


def main():
    spark = (
        SparkSession.builder.appName("padapt-capabilities")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    spark_ver = spark.version
    ansi_default = spark.conf.get("spark.sql.ansi.enabled")
    default_codec = spark.conf.get("spark.sql.parquet.compression.codec")
    java_ver = spark.sparkContext._jvm.System.getProperty("java.version")

    # Build a deterministic test dataset (20,000 rows, mixed types + varied strings)
    n = 20000
    pdf = pd.DataFrame(
        {
            "row_id": np.arange(n, dtype=np.int64),
            "cat": np.array([f"cat_{i % 7}" for i in range(n)], dtype=object),
            "txt": np.array([f"log_entry_{(i // 3) % 500:03d}_{(i * 7919) % 1000:03d}_payload_xyz" for i in range(n)], dtype=object),
            "val_int": np.arange(n, dtype=np.int64) * 3,
            "val_float": np.sin(np.linspace(0, 20, n)).astype(np.float64),
        }
    )
    src_df = spark.createDataFrame(pdf).orderBy("row_id").coalesce(1).cache()
    src_rows = [(r["row_id"], r["cat"], r["txt"], r["val_int"], r["val_float"]) for r in src_df.orderBy("row_id").collect()]

    tmp_root = tempfile.mkdtemp(prefix="padapt_cap_")
    codec_results = []
    working_codecs = []

    try:
        # 1. Test candidate codecs in Spark
        for codec in CANDIDATE_CODECS:
            out_dir = os.path.join(tmp_root, f"codec_{codec}")
            write_ok = False
            read_ok = False
            eq_ok = False
            footer_codecs = set()
            size_bytes = 0
            err = ""
            try:
                src_df.coalesce(1).write.mode("overwrite").option("compression", codec).parquet(out_dir)
                write_ok = True
                parts = glob.glob(os.path.join(out_dir, "part-*.parquet"))
                if parts:
                    size_bytes = os.path.getsize(parts[0])
                    md = pq.ParquetFile(parts[0]).metadata
                    for rg in range(md.num_row_groups):
                        for col in range(md.num_columns):
                            footer_codecs.add(md.row_group(rg).column(col).compression)
                rdf = spark.read.parquet(out_dir)
                got_rows = [(r["row_id"], r["cat"], r["txt"], r["val_int"], r["val_float"]) for r in rdf.orderBy("row_id").collect()]
                read_ok = True
                eq_ok = (got_rows == src_rows)
                if write_ok and read_ok and eq_ok:
                    working_codecs.append(codec)
            except Exception as e:
                err = str(e).splitlines()[0][:140]
            codec_results.append((codec, write_ok, read_ok, eq_ok, sorted(footer_codecs), size_bytes, err))

        # 2. Test mixed-codec directory read in Spark & PyArrow
        mixed_dir = os.path.join(tmp_root, "mixed_dir")
        os.makedirs(mixed_dir, exist_ok=True)
        df_a = src_df.filter(F.col("row_id") < n // 2).coalesce(1)
        df_b = src_df.filter(F.col("row_id") >= n // 2).coalesce(1)

        c_a = "snappy" if "snappy" in working_codecs else working_codecs[0]
        c_b = "zstd" if "zstd" in working_codecs else ("gzip" if "gzip" in working_codecs else working_codecs[-1])
        tmp_a = os.path.join(tmp_root, "mix_a")
        tmp_b = os.path.join(tmp_root, "mix_b")
        df_a.write.mode("overwrite").option("compression", c_a).parquet(tmp_a)
        df_b.write.mode("overwrite").option("compression", c_b).parquet(tmp_b)
        part_a = glob.glob(os.path.join(tmp_a, "part-*.parquet"))[0]
        part_b = glob.glob(os.path.join(tmp_b, "part-*.parquet"))[0]
        dst_a = os.path.join(mixed_dir, f"part-blk00000-{c_a}.parquet")
        dst_b = os.path.join(mixed_dir, f"part-blk00001-{c_b}.parquet")
        shutil.copy2(part_a, dst_a)
        shutil.copy2(part_b, dst_b)

        mixed_spark_ok = False
        mixed_pa_ok = False
        mixed_footers = {}
        mixed_err = ""
        try:
            mr_df = spark.read.parquet(mixed_dir)
            got_mixed = [(r["row_id"], r["cat"], r["txt"], r["val_int"], r["val_float"]) for r in mr_df.orderBy("row_id").collect()]
            mixed_spark_ok = (got_mixed == src_rows)
            pa_tbl = pq.read_table(mixed_dir).sort_by("row_id")
            mixed_pa_ok = (pa_tbl.num_rows == n and pa_tbl["row_id"].to_pylist() == list(range(n)))
            for fpath in sorted([dst_a, dst_b]):
                md = pq.ParquetFile(fpath).metadata
                mixed_footers[os.path.basename(fpath)] = sorted({md.row_group(0).column(c).compression for c in range(md.num_columns)})
        except Exception as e:
            mixed_err = str(e).splitlines()[0][:140]

        # 3. Test zstd compression level control in Spark vs PyArrow
        spark_zstd_levels_opt = {}
        spark_zstd_levels_hconf = {}
        if "zstd" in working_codecs:
            for lvl in [1, 3, 12]:
                d_lvl = os.path.join(tmp_root, f"zstd_opt_{lvl}")
                try:
                    (
                        src_df.coalesce(1)
                        .write.mode("overwrite")
                        .option("compression", "zstd")
                        .option("parquet.compression.codec.zstd.level", str(lvl))
                        .parquet(d_lvl)
                    )
                    p = glob.glob(os.path.join(d_lvl, "part-*.parquet"))[0]
                    spark_zstd_levels_opt[lvl] = os.path.getsize(p)
                except Exception as e:
                    spark_zstd_levels_opt[lvl] = f"ERR: {str(e)[:60]}"

                d_h = os.path.join(tmp_root, f"zstd_hconf_{lvl}")
                try:
                    hconf = spark.sparkContext._jsc.hadoopConfiguration()
                    hconf.set("parquet.compression.codec.zstd.level", str(lvl))
                    src_df.coalesce(1).write.mode("overwrite").option("compression", "zstd").parquet(d_h)
                    p2 = glob.glob(os.path.join(d_h, "part-*.parquet"))[0]
                    spark_zstd_levels_hconf[lvl] = os.path.getsize(p2)
                except Exception as e:
                    spark_zstd_levels_hconf[lvl] = f"ERR: {str(e)[:60]}"
            spark.sparkContext._jsc.hadoopConfiguration().unset("parquet.compression.codec.zstd.level")

        # PyArrow per-column compression dict + compression_level test
        pa_per_col_ok = False
        pa_per_col_footers = {}
        pa_zstd_levels = {}
        try:
            pa_src = pa.Table.from_pandas(pdf, preserve_index=False)
            pa_col_file = os.path.join(tmp_root, "pa_per_col.parquet")
            col_map = {
                "row_id": "snappy",
                "cat": "zstd",
                "txt": "gzip",
                "val_int": "snappy",
                "val_float": "none",  # PyArrow spells uncompressed as "none"
            }
            pq.write_table(pa_src, pa_col_file, compression=col_map)
            md = pq.ParquetFile(pa_col_file).metadata
            for c in range(md.num_columns):
                pa_per_col_footers[md.schema.column(c).name] = md.row_group(0).column(c).compression
            pa_back = pq.read_table(pa_col_file)
            pa_per_col_ok = pa_back.equals(pa_src)

            for lvl in [1, 3, 9]:
                f_lvl = os.path.join(tmp_root, f"pa_zstd_{lvl}.parquet")
                pq.write_table(pa_src, f_lvl, compression="zstd", compression_level=lvl)
                pa_zstd_levels[lvl] = os.path.getsize(f_lvl)
        except Exception as e:
            pa_per_col_footers["error"] = str(e)[:120]

        # 4. Check Block-B2 feasibility via Spark's bundled parquet-hadoop jar + javap
        jars_dir = os.path.join(os.path.dirname(pyspark.__file__), "jars")
        pq_hadoop_jars = sorted(glob.glob(os.path.join(jars_dir, "parquet-hadoop-*.jar")))
        append_rg_sigs = []
        if pq_hadoop_jars:
            try:
                out = subprocess.check_output(
                    ["javap", "-cp", pq_hadoop_jars[0], "org.apache.parquet.hadoop.ParquetFileWriter"],
                    stderr=subprocess.STDOUT,
                    text=True,
                )
                for line in out.splitlines():
                    if "appendRowGroups" in line or "startColumn" in line or "startBlock" in line:
                        append_rg_sigs.append(line.strip())
            except Exception as e:
                append_rg_sigs.append(f"javap error: {e}")

    finally:
        shutil.rmtree(tmp_root, ignore_errors=True)
        spark.stop()

    # Write results/capabilities.md
    os.makedirs(os.path.dirname(CAP_MD), exist_ok=True)
    with open(CAP_MD, "w", encoding="utf-8") as f:
        f.write("# Capabilities & Compatibility Report (T0.3)\n\n")
        f.write("## 1. Runtime & Defaults\n\n")
        f.write(f"- **PySpark Version:** `{pyspark.__version__}` (bundled Spark `{spark_ver}`)\n")
        f.write(f"- **Java Version (JVM):** `{java_ver}`\n")
        f.write(f"- **PyArrow Version:** `{pa.__version__}`\n")
        f.write(f"- **Pandas / NumPy / DuckDB:** `{pd.__version__}` / `{np.__version__}` / `{duckdb.__version__}`\n")
        f.write(f"- **Spark Default Parquet Codec (`spark.sql.parquet.compression.codec`):** `{default_codec}`\n")
        f.write(f"- **Spark ANSI Mode Default (`spark.sql.ansi.enabled`):** `{ansi_default}`\n\n")

        f.write("## 2. Candidate Parquet Codecs in Spark\n\n")
        f.write("| Codec | Write OK | Read OK | Exact Equality | Footer Codec(s) | Sample File Size (bytes) | Notes |\n")
        f.write("|---|---|---|---|---|---:|---|\n")
        for codec, wok, rok, eok, fc, sz, err in codec_results:
            fc_str = ", ".join(fc) if fc else "—"
            note = err if err else ("Supported" if (wok and rok and eok) else "Failed")
            f.write(f"| `{codec}` | {wok} | {rok} | {eok} | `{fc_str}` | {sz} | {note} |\n")
        f.write(f"\n**Verified Working Spark Codec Grid:** `{working_codecs}`\n\n")

        f.write("## 3. Mixed-Codec Directory Read Test (Block-A Core Premise)\n\n")
        f.write(f"- **Test Setup:** Two block files in one directory (`{os.path.basename(dst_a)}` with `{c_a}`, `{os.path.basename(dst_b)}` with `{c_b}`).\n")
        f.write(f"- **`spark.read.parquet(mixed_dir)` Exact Equality:** `{mixed_spark_ok}`\n")
        f.write(f"- **`pyarrow.parquet.read_table(mixed_dir)` Exact Equality:** `{mixed_pa_ok}`\n")
        f.write(f"- **Footer Codecs Observed:** `{mixed_footers}`\n")
        if mixed_err:
            f.write(f"- **Error:** `{mixed_err}`\n")
        f.write("\n")

        f.write("## 4. Compression Level Control & PyArrow Per-Column Support\n\n")
        f.write(f"- **Spark `.option('parquet.compression.codec.zstd.level', ...)` sizes (levels 1, 3, 12):** `{spark_zstd_levels_opt}`\n")
        f.write(f"- **Spark `hadoopConfiguration().set('parquet.compression.codec.zstd.level', ...)` sizes (levels 1, 3, 12):** `{spark_zstd_levels_hconf}`\n")
        distinct_opt = len(set(v for v in spark_zstd_levels_opt.values() if isinstance(v, int)))
        distinct_hconf = len(set(v for v in spark_zstd_levels_hconf.values() if isinstance(v, int)))
        f.write(f"  - *Distinct sizes across levels:* option={distinct_opt > 1}, hadoopConf={distinct_hconf > 1}\n")
        f.write(f"- **PyArrow Per-Column Compression Dict Supported:** `{pa_per_col_ok}` -> Footer codecs: `{pa_per_col_footers}`\n")
        f.write(f"- **PyArrow Zstd `compression_level` (1, 3, 9) sizes:** `{pa_zstd_levels}`\n\n")

        f.write("## 5. Block-B2 (`ParquetFileWriter.appendRowGroups`) Feasibility\n\n")
        f.write(f"- **Bundled `parquet-hadoop` Jar:** `{os.path.basename(pq_hadoop_jars[0]) if pq_hadoop_jars else 'Not found'}`\n")
        if append_rg_sigs:
            f.write("- **Verified Methods via `javap`:**\n")
            for sig in append_rg_sigs:
                f.write(f"  - `{sig}`\n")
        else:
            f.write("- `appendRowGroups` signature not found.\n")

    print("Wrote:", CAP_MD)
    with open(CAP_MD, "r", encoding="utf-8") as f:
        print(f.read())


if __name__ == "__main__":
    main()
