"""Deterministic seeded dataset generators and real-world dataset loaders."""

import hashlib
import os
import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


HEX_TABLE = np.frombuffer(b"0123456789abcdef", dtype=np.uint8)
ASCII85_TABLE = np.frombuffer(
    b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz!#$%&()*+-;<=>?@^_`{|}~",
    dtype=np.uint8,
)


def random_hex_strings(rng: np.random.Generator, n: int, n_bytes: int = 16) -> pa.Array:
    """Fast vectorized generation of `n` random hex strings of length `2 * n_bytes`."""
    if n == 0:
        return pa.array([], type=pa.string())
    raw = rng.integers(0, 256, size=(n, n_bytes), dtype=np.uint8)
    hi = (raw >> 4) & 0x0F
    lo = raw & 0x0F
    out = np.empty((n, n_bytes * 2), dtype=np.uint8)
    out[:, 0::2] = HEX_TABLE[hi]
    out[:, 1::2] = HEX_TABLE[lo]
    arr_fixed = out.view(f"S{n_bytes * 2}").ravel()
    return pa.array(arr_fixed, type=pa.binary(n_bytes * 2)).cast(pa.string())


def random_ascii_strings(rng: np.random.Generator, n: int, length: int = 48) -> pa.Array:
    """Fast vectorized generation of `n` high-entropy printable ASCII strings."""
    if n == 0:
        return pa.array([], type=pa.string())
    idx = rng.integers(0, len(ASCII85_TABLE), size=(n, length), dtype=np.uint8)
    raw = ASCII85_TABLE[idx]
    arr_fixed = raw.view(f"S{length}").ravel()
    return pa.array(arr_fixed, type=pa.binary(length)).cast(pa.string())


def choose_strings(rng: np.random.Generator, templates: list[str], n: int, probs=None) -> pa.Array:
    idx = rng.choice(len(templates), size=n, replace=True, p=probs).astype(np.int32)
    dict_arr = pa.DictionaryArray.from_arrays(pa.array(idx, type=pa.int32()), pa.array(templates, type=pa.string()))
    return dict_arr.dictionary_decode()


def add_nulls(arr: pa.Array, rng: np.random.Generator, null_prob: float) -> pa.Array:
    if null_prob <= 0:
        return arr
    mask = rng.random(len(arr)) < null_prob
    return pa.compute.if_else(pa.array(mask), pa.scalar(None, type=arr.type), arr)


def table_sha256(table: pa.Table) -> str:
    """Deterministic SHA-256 over schema + raw Arrow column buffers."""
    h = hashlib.sha256()
    h.update(str(table.schema).encode("utf-8"))
    for name in table.column_names:
        col = table[name].combine_chunks()
        h.update(name.encode("utf-8"))
        h.update(str(col.null_count).encode("utf-8"))
        for buf in col.buffers():
            if buf is not None:
                h.update(memoryview(buf))
    return h.hexdigest()


def _make_row_id(n: int) -> pa.Array:
    return pa.array(np.arange(n, dtype=np.int64), type=pa.int64())


def generate_synthetic(name: str, n: int, seed: int) -> pa.Table:
    rng = np.random.default_rng(seed)
    row_id = _make_row_id(n)

    if name == "repetitive_text":
        templates = [
            f"[INFO] worker={i % 4} module=auth status=200 latency_ms={10 + i} region=us-east-1"
            for i in range(12)
        ]
        # Grouped runs of identical log lines + small cyclic variation
        idx = (np.arange(n, dtype=np.int64) // 8) % len(templates)
        noise_mask = rng.random(n) < 0.05
        idx = np.where(noise_mask, rng.integers(0, len(templates), size=n), idx).astype(np.int32)
        txt = pa.DictionaryArray.from_arrays(pa.array(idx), pa.array(templates, type=pa.string())).dictionary_decode()
        return pa.table({"row_id": row_id, "log_msg": txt})

    if name == "low_card_category":
        cats = [f"category_{i:02d}" for i in range(32)]
        ranks = np.arange(1, len(cats) + 1, dtype=np.float64)
        probs = (1.0 / ranks)
        probs /= probs.sum()
        cat = choose_strings(rng, cats, n, probs=probs)
        regions = choose_strings(rng, ["NA", "EU", "APAC", "LATAM", "MEA", "US-W", "US-E", "UK"], n)
        return pa.table({"row_id": row_id, "cat_code": cat, "region": regions})

    if name == "high_card_text":
        rand_str = random_ascii_strings(rng, n, length=48)
        return pa.table({"row_id": row_id, "rand_payload": rand_str})

    if name == "repetitive_int":
        # Long runs of 16 discrete integer codes
        vals = np.repeat(rng.integers(100, 116, size=(n + 15) // 16, dtype=np.int64), 16)[:n]
        return pa.table({"row_id": row_id, "code_int": pa.array(vals, type=pa.int64())})

    if name == "sequential_int":
        seq = np.arange(10_000_000, 10_000_000 + n, dtype=np.int64) * 7 + (rng.integers(0, 3, size=n, dtype=np.int64))
        ts_ms = np.arange(n, dtype=np.int64) * 1000 + 1_700_000_000_000
        return pa.table({
            "row_id": row_id,
            "seq_id": pa.array(seq, type=pa.int64()),
            "ts_ms": pa.array(ts_ms, type=pa.int64()),
        })

    if name == "random_float":
        f1 = rng.normal(loc=0.0, scale=1000.0, size=n).astype(np.float64)
        f2 = rng.uniform(-1e6, 1e6, size=n).astype(np.float64)
        return pa.table({
            "row_id": row_id,
            "noise_normal": pa.array(f1, type=pa.float64()),
            "noise_uniform": pa.array(f2, type=pa.float64()),
        })

    if name == "timeseries":
        ts = pa.array(1_700_000_000_000_000 + np.arange(n, dtype=np.int64) * 1_000_000, type=pa.timestamp("us"))
        t = np.linspace(0.0, 200.0 * np.pi, n)
        sensor = np.round(50.0 + 15.0 * np.sin(t) + rng.normal(0.0, 0.05, size=n), 3).astype(np.float64)
        return pa.table({"row_id": row_id, "ts": ts, "sensor_val": pa.array(sensor, type=pa.float64())})

    if name == "mixed_table":
        cats = choose_strings(rng, [f"tier_{i}" for i in range(16)], n)
        rep_txt = choose_strings(rng, [f"ok_event_{i}" for i in range(8)], n)
        uuids = random_hex_strings(rng, n, n_bytes=12)
        rep_int = pa.array(rng.integers(0, 10, size=n, dtype=np.int64), type=pa.int64())
        seq_int = pa.array(np.arange(n, dtype=np.int64) * 5, type=pa.int64())
        rand_f = pa.array(rng.uniform(0.0, 1e5, size=n).astype(np.float64), type=pa.float64())
        sensor_f = pa.array(np.round(np.sin(np.linspace(0, 50, n)) * 20.0, 2), type=pa.float64())
        cats = add_nulls(cats, rng, 0.10)
        rand_f = add_nulls(rand_f, rng, 0.05)
        return pa.table({
            "row_id": row_id,
            "cat": cats,
            "rep_txt": rep_txt,
            "uuid_txt": uuids,
            "rep_int": rep_int,
            "seq_int": seq_int,
            "rand_f64": rand_f,
            "sensor_f64": sensor_f,
        })

    if name == "regime_shift_text":
        # Alternating 200k stretches: low-entropy log blocks vs high-entropy random 32-byte payload blocks
        seg_size = 200_000
        rep_templates = [
            f"SVC=edge-gw-{i % 4} METHOD=GET STATUS=200 MSG=heartbeat_ok_keepalive_cluster_alpha"
            for i in range(8)
        ]
        chunks_tag = []
        chunks_txt = []
        for start in range(0, n, seg_size):
            m = min(seg_size, n - start)
            seg_id = start // seg_size
            if seg_id % 2 == 0:
                idx = (np.arange(m, dtype=np.int64) // 16) % len(rep_templates)
                arr = pa.DictionaryArray.from_arrays(
                    pa.array(idx.astype(np.int32())),
                    pa.array(rep_templates, type=pa.string()),
                ).dictionary_decode()
                tag = pa.array(["repetitive"] * m, type=pa.string())
            else:
                arr = random_ascii_strings(rng, m, length=64)
                tag = pa.array(["random_ascii"] * m, type=pa.string())
            chunks_tag.append(tag)
            chunks_txt.append(arr)
        return pa.table({
            "row_id": row_id,
            "regime_tag": pa.concat_arrays(chunks_tag),
            "payload": pa.concat_arrays(chunks_txt),
        })

    if name == "regime_shift_numeric":
        seg_size = 200_000
        i_chunks, f1_chunks, f2_chunks = [], [], []
        for start in range(0, n, seg_size):
            m = min(seg_size, n - start)
            seg_id = start // seg_size
            if seg_id % 2 == 0:
                # Constant/stepped ints + smooth quantized floats
                iv = np.repeat(np.arange(1, (m + 99) // 100 + 1, dtype=np.int64), 100)[:m]
                fv1 = np.round(10.0 + 0.01 * (np.arange(m) // 50), 2).astype(np.float64)
                fv2 = np.full(m, 42.5, dtype=np.float64)
            else:
                # Full-range 64-bit random ints + uniform/normal IEEE-754 floats
                iv = rng.integers(
                    np.iinfo(np.int64).min,
                    np.iinfo(np.int64).max,
                    size=m,
                    dtype=np.int64,
                    endpoint=True,
                )
                fv1 = rng.uniform(-1e12, 1e12, size=m).astype(np.float64)
                fv2 = rng.normal(0.0, 1e6, size=m).astype(np.float64)
            i_chunks.append(pa.array(iv, type=pa.int64()))
            f1_chunks.append(pa.array(fv1, type=pa.float64()))
            f2_chunks.append(pa.array(fv2, type=pa.float64()))
        return pa.table({
            "row_id": row_id,
            "int_signal": pa.concat_arrays(i_chunks),
            "float_a": pa.concat_arrays(f1_chunks),
            "float_b": pa.concat_arrays(f2_chunks),
        })

    if name == "concatenated_sources":
        # 4 distinct sources of n//4 rows each
        q = n // 4
        sizes = [q, q, q, n - 3 * q]
        s_ids, tss, codes, metrics, payloads = [], [], [], [], []
        base_ts = 1_700_000_000_000_000
        # Source 1: Repetitive audit logs
        m = sizes[0]
        s_ids.append(pa.array(["src1_audit"] * m, type=pa.string()))
        tss.append(pa.array(base_ts + np.arange(m, dtype=np.int64) * 1_000_000, type=pa.timestamp("us")))
        codes.append(pa.array((np.arange(m) // 32 % 4).astype(np.int64), type=pa.int64()))
        metrics.append(pa.array(np.full(m, 1.0, dtype=np.float64), type=pa.float64()))
        payloads.append(choose_strings(rng, [f"AUDIT_OK_POLICY_{k}" for k in range(6)], m))

        # Source 2: Smooth sensor stream with nulls
        m = sizes[1]
        s_ids.append(pa.array(["src2_sensor"] * m, type=pa.string()))
        tss.append(pa.array(base_ts + np.arange(m, dtype=np.int64) * 1000, type=pa.timestamp("us")))
        codes.append(pa.array(np.repeat(rng.integers(10, 14, size=(m + 63) // 64), 64)[:m].astype(np.int64), type=pa.int64()))
        metrics.append(pa.array(np.round(25.0 + 2.0 * np.sin(np.linspace(0, 30, m)), 2), type=pa.float64()))
        payloads.append(add_nulls(choose_strings(rng, ["TEMP_NORMAL", "HUM_NORMAL"], m), rng, 0.80))

        # Source 3: Dense high-entropy telemetry
        m = sizes[2]
        s_ids.append(pa.array(["src3_raw_noise"] * m, type=pa.string()))
        tss.append(pa.array(base_ts + rng.integers(0, 10**12, size=m, dtype=np.int64), type=pa.timestamp("us")))
        codes.append(
            pa.array(
                rng.integers(np.iinfo(np.int64).min, np.iinfo(np.int64).max, size=m, dtype=np.int64, endpoint=True),
                type=pa.int64(),
            )
        )
        metrics.append(pa.array(rng.uniform(-1e6, 1e6, size=m).astype(np.float64), type=pa.float64()))
        payloads.append(random_ascii_strings(rng, m, length=48))

        # Source 4: Mixed clickstream
        m = sizes[3]
        s_ids.append(pa.array(["src4_click"] * m, type=pa.string()))
        tss.append(pa.array(base_ts + np.arange(m, dtype=np.int64) * 5000, type=pa.timestamp("us")))
        codes.append(pa.array(rng.integers(200, 210, size=m, dtype=np.int64), type=pa.int64()))
        metrics.append(pa.array(np.round(rng.exponential(50.0, size=m), 1), type=pa.float64()))
        urls = [f"/product/item_{k:04d}/details" for k in range(200)]
        payloads.append(choose_strings(rng, urls, m))

        return pa.table({
            "row_id": row_id,
            "source_id": pa.concat_arrays(s_ids),
            "ts": pa.concat_arrays(tss),
            "code": pa.concat_arrays(codes),
            "metric": pa.concat_arrays(metrics),
            "payload": pa.concat_arrays(payloads),
        })

    if name == "timeseries_bursty":
        # Quiet stretches (200k) alternating with noisy burst stretches (200k)
        seg_size = 200_000
        ts = pa.array(1_700_000_000_000_000 + np.arange(n, dtype=np.int64) * 1000, type=pa.timestamp("us"))
        v1_c, v2_c, st_c = [], [], []
        for start in range(0, n, seg_size):
            m = min(seg_size, n - start)
            seg_id = start // seg_size
            if seg_id % 2 == 0:
                v1_c.append(pa.array(np.full(m, 100.0, dtype=np.float64) + (np.arange(m) // 1000) * 0.1, type=pa.float64()))
                v2_c.append(pa.array(np.zeros(m, dtype=np.float64), type=pa.float64()))
                st_c.append(pa.array(["QUIET_BASELINE_OK"] * m, type=pa.string()))
            else:
                v1_c.append(pa.array(rng.normal(500.0, 2500.0, size=m).astype(np.float64), type=pa.float64()))
                v2_c.append(pa.array(rng.uniform(-1e5, 1e5, size=m).astype(np.float64), type=pa.float64()))
                st_c.append(random_ascii_strings(rng, m, length=48))
        return pa.table({
            "row_id": row_id,
            "ts": ts,
            "reading_primary": pa.concat_arrays(v1_c),
            "reading_aux": pa.concat_arrays(v2_c),
            "status_blob": pa.concat_arrays(st_c),
        })

    if name == "homogeneous_control":
        # Strictly stationary i.i.d. distribution across all blocks
        cats = choose_strings(rng, [f"grp_{k:02d}" for k in range(20)], n)
        msgs = choose_strings(rng, [f"steady_state_msg_{k:02d}" for k in range(16)], n)
        ints = pa.array(rng.integers(0, 1000, size=n, dtype=np.int64), type=pa.int64())
        flts = pa.array(np.round(rng.normal(100.0, 15.0, size=n), 3), type=pa.float64())
        tags = add_nulls(choose_strings(rng, ["A", "B", "C"], n), rng, 0.08)
        return pa.table({
            "row_id": row_id,
            "cat": cats,
            "msg": msgs,
            "val_int": ints,
            "val_flt": flts,
            "tag": tags,
        })

    raise ValueError(f"Unknown synthetic dataset: {name}")


def build_real_tpch_lineitem(raw_dir: str, sf: float = 0.5) -> tuple[pa.Table, str]:
    """Generate TPC-H lineitem via DuckDB ordered by l_shipdate with explicit int64 row_id."""
    con = duckdb.connect()
    con.execute(f"INSTALL tpch; LOAD tpch; CALL dbgen(sf={sf});")
    # Cast DECIMAL to float64 / DATE to timestamp[us] for clean Spark <-> PyArrow parity
    arrow_tbl = con.execute("""
        SELECT
            CAST(ROW_NUMBER() OVER (ORDER BY l_shipdate, l_orderkey, l_linenumber) - 1 AS BIGINT) AS row_id,
            CAST(l_orderkey AS BIGINT) AS l_orderkey,
            CAST(l_partkey AS BIGINT) AS l_partkey,
            CAST(l_suppkey AS BIGINT) AS l_suppkey,
            CAST(l_linenumber AS INT) AS l_linenumber,
            CAST(l_quantity AS DOUBLE) AS l_quantity,
            CAST(l_extendedprice AS DOUBLE) AS l_extendedprice,
            CAST(l_discount AS DOUBLE) AS l_discount,
            CAST(l_tax AS DOUBLE) AS l_tax,
            CAST(l_returnflag AS VARCHAR) AS l_returnflag,
            CAST(l_linestatus AS VARCHAR) AS l_linestatus,
            CAST(l_shipdate AS TIMESTAMP) AS l_shipdate,
            CAST(l_commitdate AS TIMESTAMP) AS l_commitdate,
            CAST(l_receiptdate AS TIMESTAMP) AS l_receiptdate,
            CAST(l_shipinstruct AS VARCHAR) AS l_shipinstruct,
            CAST(l_shipmode AS VARCHAR) AS l_shipmode,
            CAST(l_comment AS VARCHAR) AS l_comment
        FROM lineitem
        ORDER BY row_id
    """).to_arrow_table()
    if hasattr(arrow_tbl, "read_all"):
        arrow_tbl = arrow_tbl.read_all()
    con.close()
    # Ensure standard string (not large_string) for Spark/Arrow consistency
    fields = []
    cols = []
    for f in arrow_tbl.schema:
        c = arrow_tbl[f.name]
        if pa.types.is_large_string(f.type):
            c = c.cast(pa.string())
            f = pa.field(f.name, pa.string())
        fields.append(f)
        cols.append(c)
    tbl = pa.Table.from_arrays(cols, schema=pa.schema(fields))
    return tbl, f"DuckDB tpch dbgen(sf={sf}) ordered by l_shipdate"


def build_real_nyc_taxi(raw_parquet_path: str) -> tuple[pa.Table, str]:
    """Load NYC Yellow Taxi 2024-01 Parquet, order by tpep_pickup_datetime, normalize types + add row_id."""
    if not os.path.exists(raw_parquet_path):
        raise FileNotFoundError(f"Missing raw NYC taxi file: {raw_parquet_path}")
    con = duckdb.connect()
    # Read and order deterministically by pickup datetime + all tiebreakers
    arrow_tbl = con.execute(f"""
        SELECT
            CAST(ROW_NUMBER() OVER (ORDER BY tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID, total_amount) - 1 AS BIGINT) AS row_id,
            VendorID,
            tpep_pickup_datetime,
            tpep_dropoff_datetime,
            passenger_count,
            trip_distance,
            RatecodeID,
            CAST(store_and_fwd_flag AS VARCHAR) AS store_and_fwd_flag,
            PULocationID,
            DOLocationID,
            payment_type,
            fare_amount,
            extra,
            mta_tax,
            tip_amount,
            tolls_amount,
            improvement_surcharge,
            total_amount,
            congestion_surcharge,
            Airport_fee
        FROM read_parquet('{raw_parquet_path}')
        ORDER BY row_id
    """).to_arrow_table()
    if hasattr(arrow_tbl, "read_all"):
        arrow_tbl = arrow_tbl.read_all()
    con.close()
    fields = []
    cols = []
    for f in arrow_tbl.schema:
        c = arrow_tbl[f.name]
        if pa.types.is_large_string(f.type):
            c = c.cast(pa.string())
            f = pa.field(f.name, pa.string())
        fields.append(f)
        cols.append(c)
    tbl = pa.Table.from_arrays(cols, schema=pa.schema(fields))
    return tbl, "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet (NYC TLC)"


def save_canonical_parquet(table: pa.Table, out_path: str, row_group_size: int = 100_000):
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    pq.write_table(table, out_path, compression="none", row_group_size=row_group_size)
