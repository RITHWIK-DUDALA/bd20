"""Information-theoretic and structural column statistics over Apache Arrow arrays."""

import math
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc


def _combine(arr) -> pa.Array:
    return arr.combine_chunks() if isinstance(arr, pa.ChunkedArray) else arr


def column_type_family(dtype: pa.DataType) -> str:
    if pa.types.is_integer(dtype):
        return "int"
    if pa.types.is_floating(dtype):
        return "float"
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return "string"
    if pa.types.is_timestamp(dtype) or pa.types.is_date(dtype):
        return "timestamp"
    if pa.types.is_boolean(dtype):
        return "bool"
    return "other"


def shannon_entropy_bits(arr) -> tuple[float, int]:
    """Order-0, value-level Shannon entropy (bits) of an Arrow Array/ChunkedArray (nulls ignored).

    Returns (entropy_bits, distinct_non_null_count).
    """
    a = _combine(arr)
    if a.null_count == len(a):
        return 0.0, 0
    if a.null_count > 0:
        a = pc.drop_null(a)
    # Cast dictionary arrays cleanly to decoded values for value_counts
    if pa.types.is_dictionary(a.type):
        a = a.dictionary_decode()
    vc = pc.value_counts(a)
    counts = vc.field("counts").to_numpy(zero_copy_only=False).astype(np.float64)
    n = counts.sum()
    if n <= 0:
        return 0.0, 0
    distinct = int(len(counts))
    if distinct <= 1:
        return 0.0, distinct
    p = counts / n
    p = p[p > 0]
    h = float(-(p * np.log2(p)).sum())
    return h, distinct


def byte_entropy_bits(arr, max_items: int = 20000) -> float:
    """Byte-level Shannon entropy on a contiguous prefix of values (strings or numeric bytes)."""
    a = _combine(arr)
    if len(a) == 0 or a.null_count == len(a):
        return 0.0
    a = pc.drop_null(a).slice(0, min(len(a), max_items))
    if len(a) == 0:
        return 0.0
    if pa.types.is_string(a.type) or pa.types.is_large_string(a.type):
        joined = b"".join(s.encode("utf-8", errors="ignore") for s in a.to_pylist() if s is not None)
        if not joined:
            return 0.0
        buf = np.frombuffer(joined, dtype=np.uint8)
    elif pa.types.is_primitive(a.type):
        np_arr = a.to_numpy(zero_copy_only=False)
        buf = np.ascontiguousarray(np_arr).view(np.uint8)
    else:
        return 0.0
    if len(buf) == 0:
        return 0.0
    counts = np.bincount(buf, minlength=256).astype(np.float64)
    counts = counts[counts > 0]
    p = counts / counts.sum()
    return float(-(p * np.log2(p)).sum())


def run_ratio(arr) -> float:
    """Fraction of runs: (number of adjacent changes + 1) / n."""
    a = _combine(arr)
    n = len(a)
    if n == 0:
        return 0.0
    if n == 1:
        return 1.0
    if pa.types.is_dictionary(a.type):
        a = a.dictionary_decode()
    neq = pc.not_equal(a.slice(1), a.slice(0, n - 1))
    changes = pc.sum(pc.cast(pc.fill_null(neq, True), pa.int64())).as_py()
    return float((changes + 1) / n)


def sortedness(arr) -> float:
    """Fraction of adjacent non-decreasing pairs in [0, 1]."""
    a = _combine(arr)
    n = len(a)
    if n < 2:
        return 1.0
    if pa.types.is_dictionary(a.type):
        a = a.dictionary_decode()
    fam = column_type_family(a.type)
    if fam not in ("int", "float", "string", "timestamp", "bool"):
        return 0.0
    try:
        ge = pc.greater_equal(a.slice(1), a.slice(0, n - 1))
        ok = pc.sum(pc.cast(pc.fill_null(ge, False), pa.int64())).as_py()
        return float(ok / (n - 1))
    except Exception:
        return 0.0


def avg_string_len(arr) -> float:
    a = _combine(arr)
    fam = column_type_family(a.type)
    if fam != "string":
        return 0.0
    if a.null_count == len(a):
        return 0.0
    a = pc.drop_null(a)
    if len(a) == 0:
        return 0.0
    lens = pc.utf8_length(a)
    val = pc.mean(lens).as_py()
    return float(val) if val is not None else 0.0


def delta_entropy_bits(arr) -> float:
    """Order-0 Shannon entropy of consecutive differences for numeric/timestamp columns."""
    a = _combine(arr)
    n = len(a)
    if n < 2:
        return 0.0
    fam = column_type_family(a.type)
    if fam not in ("int", "float", "timestamp"):
        return 0.0
    try:
        if fam == "timestamp":
            a = pc.cast(a, pa.int64())
        elif pa.types.is_decimal(a.type):
            a = pc.cast(a, pa.float64())
        diffs = pc.subtract(a.slice(1), a.slice(0, n - 1))
        h, _ = shannon_entropy_bits(diffs)
        return float(h)
    except Exception:
        return 0.0


def profile_column(arr, col_name: str, dtype: pa.DataType) -> dict:
    """Compute full statistical + information-theoretic feature dictionary for one Arrow column."""
    n = len(arr)
    null_cnt = arr.null_count
    non_null = max(0, n - null_cnt)
    null_ratio = float(null_cnt / n) if n > 0 else 0.0

    h_bits, distinct = shannon_entropy_bits(arr)
    distinct_ratio = float(distinct / non_null) if non_null > 0 else 0.0
    entropy_norm = float(h_bits / math.log2(distinct)) if distinct > 1 else 0.0

    return {
        "column": col_name,
        "type": column_type_family(dtype),
        "n_rows_sampled": int(n),
        "null_ratio": null_ratio,
        "distinct_count": int(distinct),
        "distinct_ratio": distinct_ratio,
        "run_ratio": run_ratio(arr),
        "sortedness": sortedness(arr),
        "avg_len": avg_string_len(arr),
        "entropy_bits": h_bits,
        "entropy_norm": entropy_norm,
        "delta_entropy": delta_entropy_bits(arr),
        "byte_entropy_bits": byte_entropy_bits(arr),
    }
