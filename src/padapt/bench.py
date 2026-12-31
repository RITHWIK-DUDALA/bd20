"""Timing, Spark JVM CPU metrics, and system resource measurement utilities."""

import json
import os
import resource
import subprocess
import time
import urllib.request
import pyarrow as pa
from pyspark.sql import SparkSession


def get_spark_session(
    app_name: str = "padapt",
    master: str = "local[4]",
    driver_memory: str = "4g",
    arrow_enabled: bool = True,
) -> SparkSession:
    pa.set_cpu_count(4)
    pa.set_io_thread_count(4)
    spark = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.ui.enabled", "true")
        .config("spark.ui.port", "0")
        .config("spark.sql.execution.arrow.pyspark.enabled", str(arrow_enabled).lower())
        .config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
        .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def git_commit_hash(repo: str) -> str:
    try:
        return subprocess.check_output(
            ["git", "-C", repo, "rev-parse", "--short", "HEAD"],
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
    except Exception:
        return "unknown"


def check_drop_caches_available() -> bool:
    try:
        r = subprocess.run(
            ["sudo", "-n", "true"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=2,
        )
        return r.returncode == 0
    except Exception:
        return False


def try_drop_caches(enabled: bool) -> str:
    if not enabled:
        return "warm_cache"
    try:
        subprocess.run(["sync"], check=True)
        subprocess.run(
            ["sudo", "-n", "sh", "-c", "echo 3 > /proc/sys/vm/drop_caches"],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        return "cold_cache_dropped"
    except Exception:
        return "warm_cache"


class SparkCpuTracker:
    """Queries Spark's local REST stages API to measure JVM executorRunTime and executorCpuTime."""

    def __init__(self, spark: SparkSession):
        self.ui_url = spark.sparkContext.uiWebUrl
        self.app_id = spark.sparkContext.applicationId
        self._seen_stage_ids: set[int] = set()
        self.sync()

    def _fetch_stages(self) -> list[dict]:
        if not self.ui_url:
            return []
        url = f"{self.ui_url}/api/v1/applications/{self.app_id}/stages"
        try:
            with urllib.request.urlopen(url, timeout=5) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception:
            return []

    def sync(self):
        """Mark all currently completed stages as baseline."""
        for s in self._fetch_stages():
            if s.get("status") == "COMPLETE":
                self._seen_stage_ids.add(int(s["stageId"]))

    def snapshot_delta(self) -> tuple[float, float, int]:
        """Return (executor_cpu_s, executor_run_s, new_stages_count) since last sync/delta."""
        stages = self._fetch_stages()
        cpu_ns = 0
        run_ms = 0
        cnt = 0
        for s in stages:
            sid = int(s["stageId"])
            if s.get("status") == "COMPLETE" and sid not in self._seen_stage_ids:
                self._seen_stage_ids.add(sid)
                cpu_ns += int(s.get("executorCpuTime", 0) or 0)
                run_ms += int(s.get("executorRunTime", 0) or 0)
                cnt += 1
        return cpu_ns / 1e9, run_ms / 1e3, cnt


def py_cpu_time_s() -> float:
    r_self = resource.getrusage(resource.RUSAGE_SELF)
    r_child = resource.getrusage(resource.RUSAGE_CHILDREN)
    return float(r_self.ru_utime + r_self.ru_stime + r_child.ru_utime + r_child.ru_stime)


class PerfScope:
    """Context manager capturing wall time, Python CPU time, and Spark JVM executor CPU/Run time."""

    def __init__(self, tracker: SparkCpuTracker | None = None):
        self.tracker = tracker
        self.wall_s = 0.0
        self.py_cpu_s = 0.0
        self.spark_cpu_s = 0.0
        self.spark_run_s = 0.0

    def __enter__(self):
        if self.tracker is not None:
            self.tracker.sync()
        self._py0 = py_cpu_time_s()
        self._t0 = time.perf_counter()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.wall_s = time.perf_counter() - self._t0
        self.py_cpu_s = py_cpu_time_s() - self._py0
        if self.tracker is not None:
            scpu, srun, _ = self.tracker.snapshot_delta()
            self.spark_cpu_s = scpu
            self.spark_run_s = srun
        return False

    @property
    def total_cpu_s(self) -> float:
        # Spark JVM executorCpuTime + Python-side CPU time (or fallback to spark_run_s if 0)
        jvm = self.spark_cpu_s if self.spark_cpu_s > 0 else self.spark_run_s
        return float(jvm + self.py_cpu_s)
