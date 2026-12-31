# Entropy-Aware Adaptive Block Compression for Parquet Writers in Spark

Verified research & implementation prototype evaluating per-block lossless Parquet codec selection (`uncompressed`, `snappy`, `gzip`, `zstd`, `lz4_raw`) in Apache Spark.

## Key Artifacts
- **Execution Plan & Logs:** [PLAN.md](PLAN.md), [PROGRESS.md](PROGRESS.md), [LOGBOOK.md](LOGBOOK.md)
- **Deliverables:**
  - [report/Final_Report_Adaptive_Block_Compression.docx](report/Final_Report_Adaptive_Block_Compression.docx)
  - [report/Technical_Explainer_Adaptive_Block_Compression.docx](report/Technical_Explainer_Adaptive_Block_Compression.docx)
- **Source Package:** `src/padapt/` (`datasets.py`, `entropy.py`, `profiler.py`, `decision.py`, `spark_writer.py`, `verify.py`, `bench.py`, `oracle.py`, `stats.py`, `pyarrow_explore.py`) + `src/java/ParquetRowGroupMerger.java`
- **Web UI & API:** `server/app.py` (FastAPI) + `frontend/index.html` — run `make serve` in WSL (`~/venvs/padapt`) and open `http://localhost:8000`
- **Verification & Reproducibility:** `tests/`, `evidence/ledger.csv`, `results/MANIFEST.json`, `repro/reproduce_headline.py`

