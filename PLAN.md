# MASTER PLAN — Entropy-Aware Adaptive Block Compression for Parquet Writers in Spark

**Document type:** self-contained execution plan for an AI agent (and the two student authors).
**Version:** 3.0 (consolidated; supersedes every earlier plan, addendum or draft).
**Date of writing:** 2026-12-04.
**Deliverables at the end of this plan:**
1. A working, tested prototype (code + data generators + benchmarks).
2. A complete, reproducible, verified set of experimental results.
3. **Deliverable A:** the *Final Research Report* as a Word document (.docx) with literature citations and experiment-evidence citations.
4. **Deliverable B:** the *Technical Explainer* as a Word document (.docx) describing the whole project/model in depth with diagrams.
5. A reproducibility package (`repro/`) and an evidence ledger.

> **Read this entire file before acting.** Then work through Section 8 task by task. Do not skip gates.

---

## 0. Agent operating contract

### 0.1 Mission
Build and *experimentally evaluate* a system that chooses a lossless Parquet compression codec per **block** of rows from local data statistics (entropy plus structural features), writes with Spark, verifies exact data recovery, and compares against fixed-codec baselines and an offline oracle. Then write the two Word documents from the **measured** results.

### 0.2 Non-negotiable rules
1. **Never fabricate** references, DOIs, numbers, charts or "expected" results. Anything not measured is labelled `TODO-MEASURE`. Every number in a document must trace to a row in `results/` (Section 9).
2. **Never reformat HDFS.** Never run `hdfs namenode -format`. Do not reinstall or reconfigure the existing Hadoop 3.5.0 (`/home/lenovo/hadoop-3.5.0`, Java 17, user `lenovo`). HDFS is optional.
3. **Inspect before installing.** Use a Python virtual environment. No `sudo pip`. No large downloads without need.
4. **Lossless only.** No rounding, truncation, quantisation, or value rewriting. A run that fails verification is invalid and must not be reported as a result (log it as a failure).
5. **Benchmark on the local Linux filesystem** (WSL ext4, e.g. `/home/lenovo/...`), not `/mnt/c` or `/mnt/d`.
6. **Do not blur these distinctions** (they are marked in the report as limitations/definitions):
   - Spark *shuffle/intermediate* compression ≠ Parquet *file* compression. The base paper (PAC) studies the former.
   - Compression **codec** ≠ Parquet **encoding** (dictionary/RLE/delta). Encoding is applied before the codec.
   - Block-level ≠ column-level ≠ page-level. **Page-level codec choice is impossible** in standard Parquet (the codec is stored per column chunk).
   - Entropy ≠ compressed size. Entropy is a feature, not the decision engine.
   - Problem validation ≠ solution validation.
7. **Do not overclaim novelty.** Related work exists (Section 2.4). Use the gap wording in Section 2.5 only.
8. **Report negative and null results honestly.** If adaptive ≈ fixed, say so and explain.
9. Label every statement in documents as *Proposed*, *Implemented*, or *Measured*.
10. **Pre-registration:** the objective function, thresholds, block sizes, codec grid, and analysis plan are frozen in `configs/prereg.yaml` at Gate G3 (Section 8, Phase 3) **before** any adaptive-vs-fixed comparison is run. They may not be changed afterwards except via a logged, justified amendment that is disclosed in the report.

### 0.3 Autonomy and stopping
- Work autonomously through phases. Stop and ask the human **only** at these human gates: **HG-1** (after Phase 0 environment report), **HG-2** (if a required capability is unavailable and a fallback must be chosen), **HG-3** (final review of the two Word documents). Everything else: continue.
- After every task, append to `PROGRESS.md` (template in Appendix F): task id, what ran, outputs, pass/fail, deviations.
- If a command fails twice for the same reason, diagnose (read error, check versions/permissions/paths) and try the documented fallback (Section 12) before asking the human.
- If your execution environment differs from the student's WSL machine (e.g. a cloud sandbox), **still do the work**, but record environment specifics in `results/env.md` and state in both documents that measurements come from that environment. Do not present sandbox measurements as WSL measurements.

### 0.4 Definition of done
All of Section 14 is ticked, both `.docx` files exist and pass the QA checklists (Sections 10.5 and 11.5), and `repro/` reproduces the headline table from raw data with one command.

---

## 1. Project context (self-contained)

### 1.1 Assigned title (fixed — do not change)
**Entropy-Aware Adaptive Block Compression for Parquet Writers in Spark** (course: Big Data Analytics; academic research + implementation).

### 1.2 Original assigned statement (verbatim intent)
Existing Parquet writers apply compression settings that ignore local data properties; adaptive lossless compression research in Spark gives groundwork; use entropy-aware analysis to adaptively choose compression settings so files take less disk space without sacrificing efficient read/write times.
*Refinement:* the claim "all existing writers" is too broad; use the defensible wording in Section 2.2.

### 1.3 Team and environment (from the student; re-verify in Phase 0)
- Team: P Suchitra, D Rithwik Satya (confirm names/roll numbers before putting them in the report).
- Windows 11 + WSL2, Ubuntu distro `Ubuntu-D`, user `lenovo`. ~24 GB RAM (earlier note), ~100 GB free on D: where WSL lives (re-verify with `free -h`, `df -h /home/lenovo`).
- Hadoop 3.5.0 in pseudo-distributed mode at `/home/lenovo/hadoop-3.5.0`; Java 17 at `/usr/lib/jvm/java-17-openjdk-amd64`; HDFS user dir `/user/lenovo`; daemons verified with `jps` (NameNode, DataNode, SecondaryNameNode, ResourceManager, NodeManager). A MapReduce WordCount job completed and was verified.
- Spark, PySpark, PyArrow: **unknown, not yet checked.**

### 1.4 Status at start of this plan
| Item | Status |
|---|---|
| Topic, base paper | Done |
| Literature list (23 refs) | Collected; **only 7 verified** (Section 3) |
| Problem statement | Refined here |
| Hadoop/HDFS/WordCount | Done |
| Everything technical (data, profiler, writer, baselines, evaluation) | **Not started** |
| Report | Not started (this plan defines it) |

### 1.5 The base paper (describe accurately)
Zhu, Han, Li, *PAC: A Monitoring Framework for Performance Analysis of Compression Algorithms in Spark*, Future Generation Computer Systems 157:237–249, 2024, DOI 10.1016/j.future.2024.02.009 (metadata verified). It analyses compression in **Spark's built-in compressors for intermediate data**; identifies determinants such as I/O data sizes and call types, CPU consumption and hardware; reports that ZSTD is affected by small inputs; and reports an optimised Zlib integration with gains of up to 27%. It **does not** study Parquet file compression and **does not** choose codecs from data content. Use it for measurement methodology and motivation only. Before quoting any number, read the paper's text and confirm.

---

## 2. Problem, research questions and claims

### 2.1 Why the problem exists (premise chain — each link has a cited technical source in Section 4)
1. In common Spark workflows a Parquet write uses one codec for the write (`spark.sql.parquet.compression.codec` or the per-write `compression` option).
2. Parquet stores the codec **per column chunk** in each row group's metadata, so the format permits different codecs in different row groups/files.
3. Real data is often non-stationary along rows (logs, sensors, time series, concatenated sources) so different row ranges ("blocks") have different redundancy/entropy.
4. No single codec/level is best at all redundancy levels (trade-off between ratio and CPU).
5. Therefore choosing a codec per block *might* improve storage/performance. **This is a hypothesis to test**, not a conclusion.

### 2.2 Refined problem statement (use this wording)
> Spark writes a Parquet dataset using one compression codec per write, although real data is rarely statistically uniform along its rows: logs, sensor streams and concatenated sources move through regimes with different repetition and entropy. A single codec is therefore a compromise across blocks. We investigate whether the local entropy of each block of rows, together with inexpensive structural statistics, can select a lossless codec per block while writing with Spark, so that total storage falls compared with the best fixed codec without unacceptable write/read overhead — and we quantify when block-level adaptation helps and when the data is too uniform for it to matter.

### 2.3 Definition of "block" (state in the report)
In Hadoop/Parquet vocabulary a *block* is a horizontal slice of rows (`parquet.block.size` is the row-group size). We evaluate:

| Level | Block = | Codec chosen per | Writer path | Priority |
|---|---|---|---|---|
| **Block-A** | contiguous row range written as its own Parquet file | block (file) | Spark's native writer with `DataFrameWriter.option("compression", codec)` per block | **Mandatory** |
| **Block-B** | row group inside **one** file | (row group) — column chunks of that row group | (B1) parquet-mr low-level writer (`startBlock`, `startColumn(descriptor, valueCount, codec)`, `endColumn`), or (B2) **assemble** Block-A files into one file with `ParquetFileWriter.appendRowGroups` (copies encoded row groups) | Stretch (try B2 first) |
| Column-oracle | per column over the whole table | column | PyArrow per-column `compression` dict (exploratory) | Comparison only |
| Page-level | data page | — | **Not possible** in standard Parquet | Out of scope (explain why) |

### 2.4 Closest related work (must be discussed; limits novelty)
(Verify full metadata from publisher pages before citing.)
- **CodecDB** — Jiang et al., *Good to the Last Bit: Data-Driven Encoding with CodecDB*, SIGMOD 2021, DOI 10.1145/3448016.3457283: data-driven (learned) **encoding** selection for columnar data (Parquet encodings).
- **BtrBlocks** (TU Munich, SIGMOD 2023) and **Vortex** (project blog "Have your cake and decompress it too"): per-block cascaded lightweight encoding selection.
- Liu et al., *A Deep Dive into Common Open Formats for Analytical DBMSs*, PVLDB 16 (2023) and the journal extension [1].
- Zeng et al., empirical evaluation of columnar storage formats (VLDB; arXiv 2304.05028) — confirm exact title/venue.
- Ivanov & Pergolesi [2]; PAC [3].

### 2.5 Defensible research-gap wording
> Prior work compares file formats and codecs with global settings [1][2], studies Spark's internal compressors [3], and selects *encodings* adaptively for columnar data (CodecDB, BtrBlocks). In our review we did not find a systematic evaluation of whether **local entropy and inexpensive structural statistics of row blocks** can select the general-purpose **compression codec and level** applied by Spark's Parquet writer, compared against fixed codecs, a same-layout control, and an exhaustive per-block oracle. This is a gap in *our review*, not proof that none exists.

### 2.6 Research questions and pre-declared hypotheses
- **RQ1 Problem validation.** On datasets with local variation, how much smaller (and how different in time) is a per-block *oracle* compared with the best single fixed codec? On homogeneous data is the gain ≈ 0? — H1: gain > 0 on non-stationary data, ≈ 0 on the control.
- **RQ2 Entropy as predictor.** Does block entropy alone predict compression ratio and best codec? Do structural features add predictive power? — H2: entropy correlates with ratio but alone is insufficient to pick the best codec.
- **RQ3 Block size.** How do block size (rows per block) and number of files affect size, write time and read time? — H3: very small blocks degrade compression and read time.
- **RQ4 Overhead.** What is profiling + decision overhead relative to write time? — H4: ≤ 5% for sampled profiling.
- **RQ5 Benefit.** Does the adaptive selector beat the best fixed codec on the pre-registered objective, and how close is it to the oracle? — H5: positive on non-stationary data, none on control.
- **RQ6 (stretch).** Does row-group-level adaptation inside one file (Block-B) behave like Block-A?

### 2.7 Objective function and practical-significance thresholds (freeze at Gate G3)
Reference configuration = fixed Snappy with the same block layout. For a candidate configuration *c* over a data unit:

```
cost(c) = size(c)/size(ref) + λw · writeCPU(c)/writeCPU(ref) + λr · readCPU(c)/readCPU(ref)
```
Two profiles: **storage-priority** (λw = 0.05, λr = 0.05) and **balanced** (λw = 0.25, λr = 0.5). Always also present the Pareto view (size vs write CPU; size vs read CPU).
Practical-significance threshold (declared, not a statistical claim): adaptive is "meaningfully better" than the best fixed codec if **total size is ≥ 3% smaller** *and* read time is no more than **20% worse** *and* profiling+decision overhead ≤ **5%** of write time. Report outcomes against these thresholds whether met or not.

### 2.8 What counts as success
A rigorous, reproducible, verified answer to RQ1–RQ5 with 100% correctness (exact data recovery) and honest limitations. The adaptive method is not required to win.

---

## 3. Literature verification protocol

### 3.1 Gate
A reference may appear in the report **only** if (a) its metadata (authors, title, venue, year, volume/issue/pages or article number, DOI) is confirmed on a publisher page, DOI resolver, or a major index (Crossref, DBLP, Scopus, ACM DL, IEEE Xplore, ScienceDirect, Springer, arXiv), and (b) you recorded in `literature/ledger.csv` what the paper actually found and which problem factor it supports. If metadata cannot be confirmed, **remove the reference** and tell the human.

### 3.2 Audit results so far (batch 1, abstracts/publisher pages only; full texts not read)
| Ref | Status | Actual finding | Use |
|---|---|---|---|
| [1] Liu et al., VLDB J. 34:30 (2025) | Verified | Evaluates Arrow/Parquet/ORC in analytical DBMSs; trade-offs; size-only view overlooks query performance | Core background |
| [2] Ivanov & Pergolesi, CPE 32(5) e5523 (2020) | Verified | Format and configuration significantly affect performance; Parquet+Snappy up to ~7% gain; text-processing queries did not benefit from compression | Core evidence that compression settings matter |
| [3] PAC, FGCS 157:237–249 (2024) | Verified | Spark internal-compression monitoring; see §1.5 | Base paper (methodology) |
| [10] AFC, Inf. Sci. 654:119847 (2024) | Verified | Adaptive lossless float compression for time-series DBs | Adaptive-compression background |
| [11] ACTF, JKSUCIS 36(10):102246 (2024) | Verified | Float time-series lossless; reported avg +12.25% ratio, +27.21% speed on 30 datasets vs baselines | Supporting background |
| [17] Žalik et al., Sci. Rep. 14 (2024) | Verified | Block-based entropy-aware transform selection for **images** | Conceptual only; not tabular evidence |
| [4] Dolphin, JKSUCIS 38 (2026) | Partially verified | Existence corroborated by another paper's citation; article number/DOI unconfirmed | Pending |
| [9] "Adaptive Encoding Strategies for Lossless Floating-Point Compression" | **Suspicious** | A similarly titled arXiv paper has "Erasing-Based" in the title | Resolve before use |
| [5]–[8], [12]–[16], [18]–[23] | **Unverified** | — | Do not cite until verified |

### 3.3 Tasks (executed in Phase 1)
1. Verify all unverified references; fill `literature/ledger.csv` (columns: ref_id, citation, doi, verified_source_url, verified_date, category, key_finding, supports_factor, limitation, keep_or_remove).
2. Read the full text (or at least intro, method, experiments) for the core references [1], [2], [3], CodecDB, BtrBlocks, Zeng et al.; extract exact claims you will cite.
3. Add and verify: CodecDB, BtrBlocks, Liu et al. VLDB 2023, Zeng et al., the Apache Parquet format specification, Spark SQL Parquet data-source documentation (version used), Spark `DataFrameWriter` documentation, parquet-mr `ParquetFileWriter` javadoc, PyArrow Parquet documentation, plus codec specifications (Snappy, Zstandard RFC 8878, DEFLATE RFC 1951 / gzip RFC 1952, LZ4 format) and Shannon's 1948 paper.
4. Classify each retained source: *Directly relevant (Spark/Parquet)* · *Adaptive compression* · *Entropy/theory* · *Background only* · *Remove*.
5. Rebuild the source-mapping table: explanation first, table second, with a "specific finding" column filled only from papers actually read.
6. Search again for existing adaptive-Parquet or per-row-group codec selection work (queries: "adaptive compression codec selection Parquet", "per column chunk compression Parquet row group codec", "entropy-based codec selection columnar database", "Spark Parquet writer compression per partition"); record what you found and did not find, with dates.

### 3.4 Corrected source mapping (template; fill with real findings)
| Problem factor | Source | Specific finding | Strength |
|---|---|---|---|
| Single codec is the default write setting | Spark SQL Parquet docs; `DataFrameWriter` docs | Global session config with per-write override | Technical |
| Parquet permits codec variation across column chunks | Parquet format spec; parquet-mr `ParquetFileWriter.startColumn(descriptor, valueCount, codec)`; Liu et al. 2023 | Codec is column-chunk metadata | Technical + Direct |
| Compression choice affects performance, workload-dependent | [2], [1], [3] | See §3.2 | Direct ([2],[1]), indirect ([3]) |
| Local variation / heterogeneity | Our Phase 2/3 measurements (+ [1],[2] for format-level heterogeneity) | To be measured | Experiment |
| Adaptive selection can help | CodecDB, BtrBlocks, [10], [11] | Encoding/float-specific adaptivity | Supporting |
| Entropy as an indicator | Shannon 1948; [16] if verified; [17] (images, concept only) | Concept; tested by RQ2 | Conceptual |
| Overhead | [3]; our RQ4 measurements | Measured | Experiment |

---

## 4. Verified technical facts (with sources) and facts still to verify on the machine

### 4.1 Verified in this planning session
| Fact | Source |
|---|---|
| Spark's Parquet write option `compression` overrides `spark.sql.parquet.compression.codec`; when unset it uses the config (documented since Spark 1.4.0) | Spark `DataFrameWriter` API docs; Spark SQL Parquet data-source option table |
| Data source options can be set with `.option/.options` on `DataFrameWriter` | Spark SQL "Parquet Files" guide |
| Default Spark Parquet codec is `snappy` | Spark SQL "Parquet Files" guide |
| parquet-mr `ParquetFileWriter` exposes `startBlock(recordCount)`, `startColumn(descriptor, valueCount, compressionCodecName)`, `writeDataPage(...)`, `endColumn()`, `endBlock()` — the codec is an argument per column chunk | parquet-hadoop javadoc (1.12–1.13) |
| `ParquetFileWriter.appendRowGroups(SeekableInputStream, List<BlockMetaData>, boolean)` appends already-encoded row groups from another file | parquet-hadoop javadoc; PARQUET-382 |
| Hadoop 3.5.0 is a stable Apache release (2026-04-02), Java 17 required server-side | Apache Hadoop release page |
| PAC concerns Spark internal compression | PAC abstract/page |

### 4.2 Must be verified on the actual installation (Phase 0 tests; record in `results/capabilities.md`)
1. Installed Spark/PySpark/PyArrow/Java versions.
2. Which Parquet codecs the installed Spark can **write and read** (test each of: `uncompressed`, `snappy`, `gzip`, `zstd`, `lz4`, `lz4_raw`, `brotli`, `lzo`) — some need native libraries; only use what passes a round trip.
3. A directory containing Parquet files with **different codecs** reads correctly through `spark.read.parquet` (the core Block-A premise).
4. Footer inspection with PyArrow shows the codec actually used: `pq.ParquetFile(f).metadata.row_group(0).column(j).compression`.
5. PyArrow per-column `compression` dict and `compression_level` behaviour (exploratory path).
6. For Block-B2 only: that `appendRowGroups` preserves each source chunk's codec in the merged footer, and the merged file reads in Spark and PyArrow.
7. Spark ANSI-mode default for the installed version (affects casts/overflow in verification code).

---

## 5. System design

### 5.1 End-to-end data flow (Block-A, mandatory)
```
 Source data (seeded generators / real dataset), with explicit int64 row_id (0..N-1)
        │
        ▼
 [1] Spark loader (PySpark local[N])
        │  split into blocks by row_id range: block b = [b·B, (b+1)·B)
        ▼
 [2] Block profiler   (≤5% contiguous sample of the block, order preserved)
        │  per-column features → block feature vector
        ▼
 [3] Decision engine  (v0 fixed policy | v1 rules | v2 shallow tree | entropy-only tree | oracle (offline))
        │  codec (+level if supported) for this block
        ▼
 [4] Spark native Parquet writer:  block_df.coalesce(1).write.option("compression", codec).parquet(tmp)
        │  move part file to flat dataset dir: part-blk{b:05d}-{codec}.parquet ; log decision
        ▼
 [5] Verifier (Spark + PyArrow): schema, counts, nulls, exact values (incl. float bit patterns), order via row_id, footer codec == decision
        ▼
 [6] Benchmark logger → results/*.csv (+ MANIFEST.json with SHA-256)
```

### 5.2 Block-B extension flow (stretch)
Write blocks with chosen codecs as separate files (as above) → run a small Java/Scala utility using `ParquetFileWriter.appendRowGroups` to assemble one file → read footer to confirm per-row-group codecs → verify equality → compare with Block-A. If infeasible within the time-box, document precisely why and stop.

### 5.3 Features (profile per column, then summarise per block)
- `type`, `null_ratio`, `distinct_ratio` = distinct/n, `run_ratio` = runs/n (consecutive equal values), `sortedness` = fraction of adjacent non-decreasing pairs, `avg_len` (strings), `entropy_bits` = −Σ p log₂ p over **values** (symbol-level; also optionally byte-level on a sample), `entropy_norm` = entropy/log₂(distinct), `delta_entropy` (numeric/timestamp: entropy of consecutive differences).
- **Sampling:** use k contiguous slices totalling ≤5% of the block; never random-row sampling (it destroys run/sortedness/delta features). Test sensitivity at 1%, 5%, 10%, 100%.
- **Caveats to state:** order-0 entropy ignores order; sample entropy under-estimates high-cardinality columns; Parquet applies dictionary/RLE/delta encodings *before* the codec, so entropy of raw values is only a proxy for what the codec sees.
- Block feature vector = per-column features concatenated (and aggregated summaries: mean/min/max of entropy_norm, fraction of string/numeric columns, etc.). Keep the set small; drop features that never help (decide in Phase 3).

### 5.4 Decision engines (all produce `{block_id → codec[, level]}`)
- **v0 fixed:** one codec for all blocks (baselines).
- **v1 rules:** threshold table derived from Phase 3 results (printable/explainable).
- **v2 tree:** `sklearn.tree.DecisionTreeClassifier(max_depth ≤ 4)` on oracle labels, evaluated with **leave-one-dataset-out** cross-validation; also an **entropy-only** tree for RQ2.
- **Oracle:** per block pick the config minimising the pre-registered cost using the measured cost table. Offline brute force; label it *not deployable*.
- Optional later: cost-model regression of size/time from features. No deep learning.

### 5.5 Candidate configurations
Codec grid = intersection of what Phase 0 proves works: `{uncompressed, snappy, gzip, zstd, lz4/lz4_raw (if works), brotli (if works)}`. Levels: Spark's Parquet writer exposes level via parquet-mr/Hadoop configuration (for example `parquet.compression.codec.zstd.level` / `parquet.compression.codec.zstd.workers` for zstd in parquet-mr) — **verify names for the installed version before use**; if level cannot be set from Spark, restrict Spark experiments to codec-only and explore levels only in the PyArrow exploratory path, saying so.

### 5.6 Baselines (all with identical block layout *and* additionally as one bulk write)
Fixed uncompressed · fixed Snappy · fixed Gzip · fixed Zstd (default; plus levels if available) · fixed LZ4 (if available) · **per-block oracle** · **entropy-only adaptive** · **multi-feature adaptive** · **column-oracle** (PyArrow exploratory, comparison of granularity).

### 5.7 Design decisions to record in the report
Why Spark native writer for Block-A (standard API, comparable to practice); why PyArrow only for exploration; why contiguous sampling; why rule/tree not neural nets (interpretability, small data); why page-level excluded; small-file trade-off of Block-A; layout-controlled fixed baselines.

---

## 6. Experimental design

### 6.1 Datasets (seeded, reproducible; record SHA-256 of each generated dataset)
**Column-type datasets (RQ2 feature analysis):** (1) `repetitive_text`, (2) `low_card_category` (≤50 values), (3) `high_card_text` (random strings/UUIDs), (4) `repetitive_int`, (5) `sequential_int`, (6) `random_float`, (7) `timeseries` (timestamp + slowly varying float), (8) `mixed_table` (all kinds plus nulls).
**Non-stationary datasets (RQ1, RQ5):** (9) `regime_shift_text` (alternating repetitive vs random-string blocks), (10) `regime_shift_numeric` (constant/sequential vs random stretches), (11) `concatenated_sources` (several different tables unioned), (12) `timeseries_bursty` (quiet repeated values vs noisy bursts).
**Control:** (13) `homogeneous_control` (statistically uniform).
**Real data (≥1, ideally 2):** NYC Yellow Taxi trips (one month, time-ordered) and/or TPC-H `lineitem` generated with DuckDB (`INSTALL tpch; LOAD tpch; CALL dbgen(sf=1);`) and/or a public log dataset. Record source URL, retrieval date, licence. State honestly if a real dataset is near-stationary.
**Sizes:** develop with ~1M rows; final runs with ≥10M rows or ≥1–2 GB raw per dataset if RAM/disk allow; document actual sizes. Every dataset has an explicit `row_id` int64 column (0..N−1).

### 6.2 Factors
Block size `B ∈ {100k, 500k, 1M}` rows (add 5M if the data are large); decision engine; codec; dataset; (stretch) dictionary on/off via Parquet option `parquet.enable.dictionary`; row-group size (`parquet.block.size`) as ablation.
Run in stages, never as one giant factorial: (a) codec baselines → (b) cost tables → (c) feature analysis → (d) adaptive vs baselines → (e) ablations.

### 6.3 Measurement protocol
- One warm-up run + **≥5 measured runs** per configuration; report **median and IQR**; fresh output directory each run.
- Fix thread counts (Spark `local[N]`, record N; PyArrow `set_cpu_count`/`set_io_thread_count`); record JVM options and driver memory.
- Time with `time.perf_counter()`. CPU time: process CPU from `resource.getrusage(RUSAGE_CHILDREN)` plus self for Python-side work, and for the JVM use Spark task metrics (`executorRunTime`, `executorCpuTime`) from the Spark status API/event log; record which measure each table uses. Wall time includes everything; CPU time may exceed wall time with threads.
- Separate timings: profile, decide, write (per block and total), read full table, read one column, verify.
- Page cache: if `sudo` works, run `sync; echo 3 | sudo tee /proc/sys/vm/drop_caches` before read benchmarks; otherwise state "warm-cache reads".
- Machine hygiene: close heavy apps, plug in power, note WSL memory limits (`.wslconfig`), same shell/venv for all runs.
- Log in every results row: run_id, timestamp, git commit, dataset, B, config, software versions, thread counts, seed, outcome (ok/failed verification).

### 6.4 Statistics
Per-block paired comparison (adaptive vs fixed) with Wilcoxon signed-rank when ≥20 blocks; bootstrap 95% CIs (10 000 resamples) for relative size reduction; report effect sizes and CIs, not only p-values. Avoid claiming "significant" without a test. Multiple comparisons: state the number of comparisons; use Holm correction for the headline set.

### 6.5 Correctness verification (applies to every written dataset)
1. Schema equality (names, types, nullability).
2. Row count equality.
3. Per-column null counts equal.
4. Exact value equality via Spark `exceptAll` in both directions **and** a hash check: join on `row_id` and compare `xxhash64` over all columns; for floats also compare bit patterns (PyArrow view as uint64) so NaN/−0.0 are exact.
5. Order preserved (`row_id` monotonic after sorting by file/block order).
6. Footer check: for each file, `pq.ParquetFile(f).metadata` per-column-chunk codec equals the decision logged for that block.
7. Cross-reader: read with Spark **and** PyArrow; both must equal source.
A failure invalidates the run; log it in `results/failures.csv`.

---

## 7. Repository layout (create at `/home/lenovo/parquet-adaptive/`)
```
parquet-adaptive/
├── PLAN.md                 # this file (copy)
├── PROGRESS.md             # running log (Appendix F)
├── README.md
├── Makefile                # make env | data | caps | baseline | costs | analysis | adaptive | ablate | report | all
├── requirements.txt
├── configs/
│   ├── experiment.yaml     # sizes, seeds, repeats, B values, codec grid
│   └── prereg.yaml         # frozen at Gate G3: objective, λ, thresholds, analysis plan
├── src/padapt/
│   ├── datasets.py  entropy.py  profiler.py  decision.py
│   ├── spark_writer.py  pyarrow_explore.py  verify.py  bench.py  oracle.py  stats.py
├── scripts/                # 00_env.sh … one script per task group
├── data/                   # generated/real data (gitignored; checksums in results/)
├── results/                # raw CSVs, env.md, capabilities.md, MANIFEST.json (committed)
├── evidence/               # evidence ledger (Section 9)
├── literature/             # ledger.csv, notes/
├── figures/                # PNG ≥ 200 dpi + source data CSV per figure
├── report/                 # build_report.py, build_explainer.py, templates, output .docx
├── tests/
└── repro/                  # README + one-command reproduction of headline table
```
Use Git; commit after each task; record the commit hash in results rows.

---

## 8. Phased execution plan (task by task)

Notation: **Do** → **Output** → **Accept** (pass criteria). Record each task in `PROGRESS.md`.

### Phase 0 — Environment and capability discovery (no installs yet)
- **T0.1 Inspect.**
  Do: `hadoop version; java -version; echo "JAVA_HOME=$JAVA_HOME"; spark-submit --version 2>&1 | head -5; python3 --version; pip list 2>/dev/null | grep -i -E "pyspark|pyarrow|pandas|numpy|scikit|matplotlib|duckdb|docx"; nproc; free -h; df -h /home/lenovo; which soffice dot pdftoppm`.
  Output: `results/env.md`. Accept: file lists every version or "not installed".
- **T0.2 Safe setup.**
  Do: `python3 -m venv ~/venvs/padapt && source ~/venvs/padapt/bin/activate`; install only missing packages: `pip install pyspark pyarrow pandas numpy scipy scikit-learn matplotlib pyyaml psutil python-docx duckdb`. Match PySpark to an existing Spark if one exists; otherwise note that pip-installed PySpark bundles Spark and needs a supported Java (record which). Keep Hadoop on Java 17 (do not change system defaults; set `JAVA_HOME` only inside the venv activation script if needed).
  Accept: `python -c "import pyspark, pyarrow; print(pyspark.__version__, pyarrow.__version__)"` prints.
- **T0.3 Capability tests (Section 4.2 items 2–7).** Write `scripts/00_capabilities.py` that, for every candidate codec, writes a small DataFrame with `option("compression", c)`, reads it back, compares, and inspects the footer codec; writes a mixed-codec directory (two files, two codecs) and reads it as one table; records Spark ANSI mode; tests PyArrow per-column dict.
  Output: `results/capabilities.md` (table: codec → write ok/read ok/footer codec/level settable). Accept: at least snappy, gzip, zstd, uncompressed pass and mixed-codec directory reads correctly. If not, see Section 12.
- **HG-1 (human gate):** show `env.md` and `capabilities.md` to the human; confirm the codec grid and whether Block-B is feasible. Also ask the one open question: *does the faculty accept Spark-driven per-block codec selection via `option("compression")` as "Parquet writer in Spark", or must parquet-mr itself be modified?* (Proceed with Block-A meanwhile.)

### Phase 1 — Literature audit (can run in parallel with Phase 0–2)
- **T1.1–T1.6** exactly as Section 3.3. Output: `literature/ledger.csv`, `literature/mapping.md`, a verified `references.bib`/IEEE list.
  Accept: every retained reference has verified metadata + a recorded finding; the three category summaries and the gap statement are rewritten from verified content; unverifiable references removed with a note.

### Phase 2 — Datasets
- **T2.1 Generators** `datasets.py` with fixed seeds and `row_id`; **T2.2 real data** download/generate; **T2.3 manifest** `results/datasets.csv` (rows, columns, dtypes, raw Arrow bytes, SHA-256). Accept: regenerating with the same seed yields identical SHA-256; unit tests check shapes/row_id continuity; non-stationary datasets show visibly different block statistics (plot block entropy vs block index → `figures/F_block_entropy_<dataset>.png`).

### Phase 3 — Baselines, cost tables, problem validation, feature analysis
- **T3.1 Bulk fixed-codec baseline** (Spark, whole table, one write per codec): size, write wall/CPU, read wall/CPU, verified. Output `results/baseline_bulk.csv`.
- **T3.2 Per-block cost table**: for every dataset × B × block × codec: size, write time, read time (read each block file) — Spark native writer. Output `results/cost_table.csv`. (Fast exploratory duplicate in PyArrow allowed; label source column `writer=spark|pyarrow`.)
- **T3.3 Layout-controlled fixed baselines** (same blocks/files, single codec). Output `results/baseline_layout.csv`.
- **T3.4 Oracle** from the cost table with both objective profiles: `results/oracle.csv`. Compute RQ1: oracle vs best fixed (size and cost), per dataset and B.
- **T3.5 Feature extraction** per block (and per column) on 1/5/10/100% samples: `results/features.csv`. Measure profiling time.
- **T3.6 Feature analysis (RQ2):** Spearman correlations (feature vs compression ratio per codec); entropy-only vs multi-feature classification of oracle-best codec with leave-one-dataset-out CV (accuracy, confusion matrix, top-1 cost regret); figures: scatter entropy vs ratio coloured by best codec, feature importance, sampling-sensitivity curves.
- **T3.7 Problem-validation write-up** (`results/problem_validation.md`): answer RQ1 with numbers (including "no gain" cases). If the oracle gain on every non-stationary dataset is < 1%, still proceed but flag in HG-2 that the problem may be weak; fall back per Section 12.
- **Gate G3 (freeze):** write `configs/prereg.yaml` (objective, λ, thresholds, block sizes, codec grid, tests). Commit. From now on no tuning on adaptive-vs-fixed outcomes.

### Phase 4 — Decision engines
- **T4.1** implement `decision.py`: v1 rules (derived only from training datasets), v2 tree, entropy-only tree; serialise decisions per block to CSV. Print the rule table / tree (`figures/F_tree.png`, text export).
- **T4.2** leave-one-dataset-out protocol: for each held-out dataset, train/calibrate on the others, decide for the held-out blocks, record regret vs oracle. Output `results/decisions_loo.csv`.
  Accept: unit tests: decisions only use allowed codecs; held-out data never used in training.

### Phase 5 — Adaptive Spark writer (core implementation)
- **T5.1** `spark_writer.py`: implements the Section 5.1 flow with policy objects (fixed/rules/tree/entropy-only/oracle-replay). Writes flat dataset `out/<dataset>_<B>_<policy>/part-blk{b:05d}-{codec}.parquet`; logs `block_decisions.csv`.
- **T5.2 Verification** per Section 6.5 on every output (automated in the writer; a test asserts footer codec == decision for each block — "never merely print a recommendation").
- **T5.3 End-to-end runs** with the measurement protocol: all datasets × B × policies (including layout-controlled fixed baselines and bulk baselines), ≥5 runs. Include profiling + decision time as separate columns and in end-to-end time. Output `results/e2e.csv`.
- **T5.4 Optional:** exercise HDFS: write the best-policy output of one dataset to `hdfs://localhost:9000/user/lenovo/padapt/...` and read it back (demonstrates integration with the existing Hadoop setup). Do not alter HDFS configuration.
- **Accept:** all e2e rows verified ok; `block_decisions.csv` shows diverse codec choices on non-stationary data and near-constant choice on the control.

### Phase 6 — Evaluation and ablations
- **T6.1 Headline table** (per dataset and aggregated): rows = fixed uncompressed/Snappy/Gzip/Zstd/(LZ4), entropy-only, multi-feature, oracle; columns = total size, ratio, write wall/CPU, read wall/CPU, profile+decision overhead, #files, correctness. Compute against the pre-registered thresholds (Section 2.7).
- **T6.2 Statistics** per Section 6.4.
- **T6.3 Ablations:** block size; sample fraction; feature subsets; Parquet dictionary on/off (if configurable); row-group size; number of Spark threads (optional).
- **T6.4 Failure analysis:** blocks where the selector chose poorly (regret > x%), why (feature overlap? sampling error?), with examples.
- **T6.5 Pareto and cost plots**, per dataset.
- **T6.6 (Stretch) Block-B2:** assemble a mixed-codec single file with `appendRowGroups` (small Java/Scala utility compiled against the jars Spark ships; Java 17); verify footer per row group, read in Spark/PyArrow, compare size/read time with Block-A. If not feasible after a time-box, write a short "negative result" note with the exact error and stop.
- **Accept:** every figure and table is generated by a script from `results/` (no hand-typed numbers); `evidence/` ledger populated (Section 9).

### Phase 7 — Deliverable A: Final Research Report (.docx) — see Section 10
### Phase 8 — Deliverable B: Technical Explainer (.docx) — see Section 11
### Phase 9 — Reproducibility, QA and handover — see Section 13
- **HG-3 (human gate):** the human reviews both documents; fix issues; produce final versions.

---

## 9. Evidence ledger ("proof cited")

Purpose: every claim in the documents is traceable to raw data or a verified source.

### 9.1 Evidence IDs
- `E-xxx` experiment evidence: a row in `evidence/ledger.csv` with columns: `evidence_id, claim_text, result_file, filter_expression, run_ids, script, git_commit, sha256_of_result_file, figure_or_table_id`.
- `L-xxx` literature evidence: row in `literature/ledger.csv` with verified source URL/DOI and the finding.
- `T-xxx` technical documentation evidence: URL, version, retrieval date (e.g. Spark docs, parquet-mr javadoc, Parquet spec, PyArrow docs).

### 9.2 Rules
- `results/MANIFEST.json` stores SHA-256 for every raw results file and dataset; regenerate when files change; the report's appendix prints the manifest hash.
- The report generator (`report/build_report.py`) reads CSVs and inserts numbers/figures; it fails if a referenced evidence ID is missing. No manual number entry.
- Each results table/figure caption ends with "Evidence: E-0xx, E-0yy".
- Literature citations use IEEE numbering `[n]` and appear only if present in the verified ledger; technical documentation is cited as `[T-n]` entries in the reference list (or numbered references with URLs and access dates).

---

## 10. Deliverable A — Final Research Report (Word, .docx)

### 10.1 Format and generation
- Create with the available docx tooling: first check for `/mnt/skills/public/docx/SKILL.md` and follow it if present; otherwise use `python-docx`. Page: A4, margins 2.5 cm, body 11 pt serif/sans (consistent), headings numbered, captions for every figure/table, automatic table of contents, list of figures/tables, page numbers, header with short title.
- Length target: 25–40 pages including appendices. Figures PNG ≥ 200 dpi, readable in greyscale, axes labelled with units.
- Output: `report/Final_Report_Adaptive_Block_Compression.docx`.

### 10.2 Required structure and content
1. **Title page:** assigned title; course; team names/roll numbers (confirm); guide/faculty (ask); date.
2. **Abstract** (≤250 words): problem, method, headline measured result (include negative results), limitation.
3. **Introduction:** Spark/Parquet context; why compression matters; objective; contributions (labelled Implemented/Measured only).
4. **Background:** Parquet anatomy (file → row groups → column chunks → pages; where codec and encoding live), Spark write path, codecs, entropy.
5. **Literature review** in the three categories (Spark/Hadoop/columnar; adaptive lossless compression; entropy/theory) using **verified** references only; include the closest-work subsection (CodecDB, BtrBlocks) and the base-paper section stating what PAC does and does not address.
6. **Problem identification:** explanation of each factor, then the corrected source-mapping table (Section 3.4) with verified findings.
7. **Problem statement and research gap:** wording from Sections 2.2 and 2.5; RQs and hypotheses.
8. **Objectives and scope:** includes explicit "Block-A implemented / Block-B status / page-level impossible".
9. **Proposed system:** architecture diagram, data flow, features, decision engines, pseudocode, design decisions, objective function.
10. **Implementation:** repository, technologies and versions, Spark writer flow, verification, key code excerpts (short).
11. **Experimental setup:** hardware/software, datasets table (with SHA-256 prefix), factors, protocol, statistics, pre-registration statement.
12. **Problem validation results (RQ1):** numbers, figures; include null results.
13. **Feature analysis (RQ2, RQ3):** entropy vs structural features; sampling sensitivity.
14. **Adaptive evaluation (RQ4, RQ5):** headline table vs thresholds, Pareto plots, overhead, correctness table, ablations, failure analysis, stretch results (Block-B) or documented infeasibility.
15. **Discussion:** when adaptation helps/does not; why; interpretation vs hypotheses H1–H5; practical guidance.
16. **Threats to validity and limitations:** synthetic data realism, single machine/WSL, small-file effect, order-0 entropy, Spark local mode vs cluster, codec library versions, sampling, objective choice, cache effects, possible differences between Spark and PyArrow writers.
17. **Conclusion and future work.**
18. **References (IEEE):** verified literature + technical docs with access dates.
19. **Appendices:** A. Evidence ledger table (E-ids → files, run IDs, commit, SHA-256); B. Full result tables; C. Environment and capability report; D. Dataset specifications and generators; E. Correctness-verification summary; F. Reproduction instructions; G. Amendments to the pre-registration (if any); H. Literature ledger summary.

### 10.3 Writing rules
Plain, precise language; each claim labelled by status (Proposed/Implemented/Measured); every measured claim carries an evidence ID; do not use "novel" without qualification; state exact versions; include confidence intervals; explain terms at first use.

### 10.4 Figures and tables (generated by script)
F1 problem illustration (global vs block-adaptive) · F2 Parquet anatomy · F3 architecture · F4 block-entropy profiles per dataset · F5 entropy vs ratio scatter · F6 feature importance/decision tree · F7 headline size comparison · F8 Pareto plots · F9 overhead breakdown · F10 block-size ablation · F11 codec-choice distribution per dataset · T-tables: datasets, capability matrix, headline results, statistics, correctness summary, evidence ledger.

### 10.5 QA checklist (must all pass)
- [ ] Every number appears in `results/` and has an evidence ID; spot-check 10 random numbers manually.
- [ ] Every reference verified in `literature/ledger.csv`; no placeholder DOIs; in-text numbers match the reference list.
- [ ] No sentence claims PAC studies Parquet or implements adaptive selection.
- [ ] Page-level adaptation is not claimed; granularity stated exactly.
- [ ] Spark vs PyArrow writer role stated correctly.
- [ ] Negative/null results present where they occurred.
- [ ] Document opens; TOC/figure numbering correct; no overflowing tables; fonts consistent. Convert to PDF (`soffice --headless --convert-to pdf`) and inspect pages as images (`pdftoppm -r 60`) if tools exist.

---

## 11. Deliverable B — Technical Explainer (Word, .docx)

Purpose: a detailed, readable explanation of the entire project/model for a reader who knows basic programming but not Spark/Parquet internals (suitable for viva preparation and handover).
Output: `report/Technical_Explainer_Adaptive_Block_Compression.docx` (target 30–50 pages, diagram-heavy).

### 11.1 Structure
1. **The one-page summary:** problem → idea → what we built → what we found (from measured results; no invented numbers).
2. **Concepts from scratch:** data compression; lossless vs lossy; entropy (with a worked numeric example computed in code from a small column); dictionary/RLE/delta encodings; codecs (Snappy/Gzip/Zstd/LZ4: what each trades); columnar storage; Parquet anatomy; Spark's role; Hadoop/HDFS role in this project.
3. **The problem:** walk through the premise chain (Section 2.1) with a concrete example of regime-shifting data where one codec is a compromise.
4. **What block means** here; Block-A vs Block-B vs page-level (and why page-level is impossible).
5. **System model:** each component with inputs/outputs/algorithms: loader, blocker, profiler, feature definitions (with formulas and a worked example), decision engines (rules, tree, entropy-only, oracle), writer, verifier, benchmark logger.
6. **The objective function:** formula, meaning of λ, why two profiles, why pre-registration.
7. **Experimental design:** datasets (with block-entropy plots), factors, protocol, statistics, correctness checks — explained step by step.
8. **Results walkthrough:** each headline figure explained, including how to read Pareto plots; what worked, what did not, why.
9. **Reproducing everything:** repository tour, commands, expected outputs.
10. **Limitations, threats, and honest scope.**
11. **Viva preparation:** 30 likely questions with answers grounded in the project (e.g. "Why not page-level?", "Is entropy enough?", "How do you know it is lossless?", "What does PAC contribute and not contribute?", "Why PyArrow vs Spark?", "What if blocks are homogeneous?").
12. **Glossary** and **index of figures**.
13. **Where each claim is evidenced** (pointer table to the evidence ledger).

### 11.2 Required diagrams (generate with matplotlib; graphviz only if `dot` exists; no external network)
D1 Problem picture: data stream with entropy regimes vs a single codec vs block-adaptive codec choices.
D2 Parquet file anatomy: file → row groups → column chunks → pages; show **codec in column-chunk metadata**, encoding per page, footer.
D3 Spark→Parquet write stack: `DataFrameWriter.option("compression")` → Parquet data source → parquet-mr writer → codec; where Block-A intervenes and where Block-B would.
D4 System architecture (components and data flow, Section 5.1).
D5 Sequence diagram for one block: profile → features → decide → write → verify → log.
D6 Feature computation illustration (worked example of entropy, run ratio, sortedness, delta entropy on a small column).
D7 Entropy intuition: histograms of low vs high entropy columns annotated with measured compression ratios.
D8 Decision engine: the trained tree (plotted from the actual model) and the rule table.
D9 Experiment matrix: datasets × block sizes × policies × metrics.
D10 Verification pipeline (the seven checks).
D11 Block-A vs Block-B vs column-oracle comparison diagram.
D12 Results figures reused: headline size/time, Pareto, overhead, codec-choice distribution, ablations.
D13 Project timeline / phase gates diagram.
D14 Threats-to-validity map.
Each diagram: caption, one paragraph "how to read this", and source/evidence ID when data-driven. Use consistent colours and greyscale-safe markers.

### 11.3 Worked example requirement
Pick one actual block from a non-stationary dataset; show its sampled values, computed features, the engine's decision, the resulting file size per codec (from `cost_table.csv`), the oracle choice and the footer showing the codec in the written file. All numbers must come from the real run (cite evidence IDs).

### 11.4 Generation
Same toolchain as Deliverable A (`report/build_explainer.py`), numbers/figures pulled from `results/` and `figures/`.

### 11.5 QA checklist
- [ ] All 14 diagrams present, legible at 100% zoom, captioned, referenced in text.
- [ ] Worked example numbers match raw CSV.
- [ ] Concepts explained before use; glossary complete.
- [ ] Viva Q&A answers consistent with measured results and stated limitations.
- [ ] No unverified claims; no fabricated numbers; same terminology as the Final Report.

---

## 12. Risks and fallbacks

| Risk | Detection | Fallback |
|---|---|---|
| Mixed-codec directory fails to read in Spark | T0.3 | Check codec spelling and libraries; test each codec pair; restrict grid to working codecs. If still failing, use partition-per-codec layout (`block=` directories) and document |
| zstd/lz4/brotli not available | T0.3 | Grid reduces to what works; document; the study can run with snappy/gzip/zstd/uncompressed |
| Level control unavailable in Spark | §5.5 | Codec-only adaptation in Spark; levels explored in PyArrow exploratory path only |
| Oracle gain ≈ 0 on non-stationary data | T3.4 | Strengthen non-stationarity in generators (documented), test more block sizes, add more real data; if still ≈ 0, report as a legitimate negative finding and shift emphasis to RQ2/RQ3/overhead; do not manipulate |
| Entropy uninformative | T3.6 | Report; structural features carry signal; keep entropy analysis as a result |
| Small-file overhead dominates | T6.3 | Report; recommend larger B; also compare against same-layout controls |
| Timing noise | repeats | More repeats; report IQR; mention WSL noise |
| Java/Spark version conflict | T0.2 | Use Spark-compatible Java only for Spark; leave Hadoop untouched; run exploratory Phase 2–3 in PyArrow |
| RAM/disk shortage | T2/T5 | Reduce dataset size; document; delete intermediate outputs after verification (keep manifests) |
| Block-B infeasible | T6.6 | Negative-result note; keep claims at Block-A |
| Executing environment lacks Spark/Java | T0.1 | Install in venv (pyspark bundles Spark) if Java available; otherwise ask human (HG-2) |
| Reference cannot be verified | §3.1 | Remove; tell the human |
| Documents tooling missing | T0.1 | `pip install python-docx`; if still failing deliver `.docx` via docx-js or ask human |

---

## 13. Reproducibility package and handover
- `repro/README.md`: environment recreation (venv, versions), `make all` target order, expected runtime, seeds, how to verify `results/MANIFEST.json`.
- `repro/` includes small-scale configs (`experiment.small.yaml`) that run in ≤30 minutes and reproduce the *shape* of the headline table, plus the full-scale config used for the report.
- Provide `requirements.txt` with pinned versions, `results/env.md`, and the git commit hash of the final results.
- Final archive: code, configs, results CSVs, ledgers, figures, both `.docx` files, a PDF export of each if possible.

---

## 14. Final checklist (all must be ticked before claiming completion)
- [ ] `results/capabilities.md` shows working codecs and mixed-codec directory read.
- [ ] All 13+ datasets generated with SHA-256 manifest; ≥1 real dataset.
- [ ] Baselines (bulk and layout-controlled), cost table, oracle, features complete.
- [ ] `configs/prereg.yaml` committed **before** adaptive comparisons.
- [ ] Adaptive Spark writer implemented; footer codec == decision for every block (test passes).
- [ ] Every e2e run verified lossless (seven checks); `failures.csv` reviewed.
- [ ] RQ1–RQ5 answered with numbers, CIs and statements against the thresholds (including negative results).
- [ ] Ablations done; Block-B attempted and outcome documented.
- [ ] Literature ledger complete; unverifiable references removed; mapping table rebuilt.
- [ ] Evidence ledger populated; every number in both documents traceable.
- [ ] Deliverable A and Deliverable B generated, QA checklists passed, human review (HG-3) completed.
- [ ] `repro/` reproduces headline table.
- [ ] `PROGRESS.md` complete.

---

## Appendix A — Configuration templates

```yaml
# configs/experiment.yaml
seed: 20261204
rows_dev: 1000000
rows_final: 10000000
block_rows: [100000, 500000, 1000000]
repeats: 5
warmup: 1
spark:
  master: "local[4]"          # set N to physical cores minus 1; record in results
  driver_memory: "8g"
codec_grid: [uncompressed, snappy, gzip, zstd]   # extend after T0.3
sample_fraction: 0.05
sample_slices: 5
```
```yaml
# configs/prereg.yaml  (FREEZE AT GATE G3 — do not edit afterwards without an amendment)
reference_codec: snappy
objective_profiles:
  storage_priority: {lambda_write: 0.05, lambda_read: 0.05}
  balanced:         {lambda_write: 0.25, lambda_read: 0.5}
practical_significance:
  min_size_reduction_vs_best_fixed: 0.03
  max_read_time_increase: 0.20
  max_profile_overhead_vs_write: 0.05
statistics: {paired_test: wilcoxon, bootstrap_resamples: 10000, ci: 0.95, correction: holm}
block_rows: [100000, 500000, 1000000]
decision_engines: [fixed, rules_v1, tree_v2, entropy_only_tree, oracle]
cv: leave_one_dataset_out
```

## Appendix B — Core code skeletons (must be tested before use)

```python
# entropy.py
import numpy as np, pyarrow as pa, pyarrow.compute as pc

def shannon_entropy_bits(arr) -> float:
    """Order-0, value-level entropy of an Arrow Array/ChunkedArray (nulls ignored)."""
    vc = pc.value_counts(arr)
    counts = vc.field("counts").to_numpy(zero_copy_only=False).astype(np.float64)
    n = counts.sum()
    if n == 0:
        return 0.0
    p = counts / n
    return float(-(p * np.log2(p)).sum())

def run_ratio(arr) -> float:
    a = arr.combine_chunks() if isinstance(arr, pa.ChunkedArray) else arr
    n = len(a)
    if n < 2: return 0.0
    neq = pc.not_equal(a.slice(1), a.slice(0, n - 1))
    changes = pc.sum(pc.cast(pc.fill_null(neq, True), pa.int64())).as_py()
    return (changes + 1) / n

def sortedness(arr) -> float:
    a = arr.combine_chunks() if isinstance(arr, pa.ChunkedArray) else arr
    n = len(a)
    if n < 2: return 1.0
    ge = pc.greater_equal(a.slice(1), a.slice(0, n - 1))
    return pc.sum(pc.cast(pc.fill_null(ge, False), pa.int64())).as_py() / (n - 1)
```

```python
# spark_writer.py  (Block-A core; adapt names)
import glob, os, shutil, time
from pyspark.sql import SparkSession, functions as F

def write_block(df, lo, hi, codec, out_dir, block_id):
    tmp = f"{out_dir}/_tmp_blk{block_id:05d}"
    blk = df.filter((F.col("row_id") >= lo) & (F.col("row_id") < hi)).coalesce(1)
    t0 = time.perf_counter()
    blk.write.mode("overwrite").option("compression", codec).parquet(tmp)
    wall = time.perf_counter() - t0
    part = glob.glob(f"{tmp}/part-*.parquet")
    assert len(part) == 1, f"expected 1 part file, got {part}"
    final = f"{out_dir}/part-blk{block_id:05d}-{codec}.parquet"
    shutil.move(part[0], final)
    shutil.rmtree(tmp)
    return final, wall

def profile_block(df, lo, hi, frac=0.05, slices=5):
    """Contiguous sampling: `slices` equal sub-ranges inside [lo, hi). Returns an Arrow table."""
    import pyarrow as pa
    n = hi - lo; per = max(1, int(n * frac / slices)); step = n // slices
    cond = None
    for s in range(slices):
        a = lo + s * step
        c = (F.col("row_id") >= a) & (F.col("row_id") < a + per)
        cond = c if cond is None else (cond | c)
    return pa.Table.from_pandas(df.filter(cond).toPandas())
```

```python
# verify.py (core)
import pyarrow.parquet as pq

def footer_codecs(path):
    md = pq.ParquetFile(path).metadata
    return {md.schema.column(j).name: [md.row_group(i).column(j).compression
                                       for i in range(md.num_row_groups)]
            for j in range(md.num_columns)}

def assert_codec(path, expected):
    got = {c for codecs in footer_codecs(path).values() for c in codecs}
    assert got == {expected.upper()}, f"{path}: footer codecs {got} != {expected}"
```
(PyArrow reports codec names in upper case such as `SNAPPY`, `ZSTD`, `GZIP`, `UNCOMPRESSED` — confirm in T0.3.)

```python
# decision.py (v2 tree sketch)
from sklearn.tree import DecisionTreeClassifier
def train_tree(X, y, max_depth=3):
    return DecisionTreeClassifier(max_depth=max_depth, random_state=0).fit(X, y)
```

```python
# bench cost (objective)
def cost(size, wcpu, rcpu, ref, lam_w, lam_r):
    return size/ref["size"] + lam_w*wcpu/ref["wcpu"] + lam_r*rcpu/ref["rcpu"]
```

## Appendix C — Results file schemas
- `results/datasets.csv`: dataset, rows, columns, dtypes, arrow_bytes, sha256, source, seed.
- `results/cost_table.csv`: dataset, block_rows, block_id, codec, writer, size_bytes, write_wall_s, write_cpu_s, read_wall_s, read_cpu_s, run_id, ok.
- `results/features.csv`: dataset, block_rows, block_id, column, sample_fraction, type, null_ratio, distinct_ratio, run_ratio, sortedness, avg_len, entropy_bits, entropy_norm, delta_entropy, profile_time_s.
- `results/block_decisions.csv`: dataset, block_rows, policy, block_id, codec, rule_or_leaf, decision_time_s.
- `results/e2e.csv`: run_id, dataset, block_rows, policy, total_size_bytes, n_files, profile_s, decide_s, write_wall_s, write_cpu_s, read_wall_s, read_cpu_s, verify_ok, versions, git_commit.
- `results/failures.csv`: run_id, stage, error, details.

## Appendix D — Command cheat sheet (WSL)
```bash
cd ~/parquet-adaptive && source ~/venvs/padapt/bin/activate
make env && make caps          # Phase 0
make data                      # Phase 2
make baseline costs analysis   # Phase 3
make adaptive ablate           # Phases 5–6
make report                    # Phases 7–8 (build both .docx)
sha256sum results/*.csv > results/checksums.txt
```
Never run: `hdfs namenode -format`.

## Appendix E — Viva/faculty readiness notes
Be able to state: what PAC does/doesn't do; why page-level is impossible; what "block" means; the difference between codec and encoding; why entropy alone is insufficient; how lossless recovery was verified; what the oracle is and why it is not deployable; what happened on the control dataset; limitations of a single-machine WSL setup.

## Appendix F — PROGRESS.md template
```
## <date time> — Task <id>: <title>
Commands run:
Outputs/files:
Result: PASS | FAIL | PARTIAL
Deviations from plan (and why):
Evidence IDs created:
Next task:
```
