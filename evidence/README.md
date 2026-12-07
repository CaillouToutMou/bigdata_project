# Evidence

Each screenshot shows the Onyxia namespace (`user-<username>`, printed by `echo $KUBERNETES_NAMESPACE`) and the date and time (`date` in the terminal, or the clock of the desktop). Numbered in execution order.

| File | Shows | Component |
|---|---|---|
| `01_onyxia_service.png` | Onyxia "My Services" page with the running `vscode-pyspark` service and its image tag | Onyxia |
| `02_download_checksums.png` | `download_raw.sh`: three `OK` checksum lines, total 4,564,283 bytes | raw data |
| `03_s3_bronze_upload.png` | `upload_bronze.sh` output and `aws s3 ls` of the bronze prefix | S3 |
| `04_spark_bronze_to_silver.png` | `bronze_to_silver.py` log: row counts and the quality table | Spark |
| `05_spark_ui.png` | Spark UI, completed jobs of the run | Spark |
| `06_spark_silver_to_gold.png` | `silver_to_gold.py` log with the `by_decade` table | Spark |
| `07_duckdb_verification.png` | `verify_duckdb.py`: 3 × PASS and the records table | DuckDB |
| `08_s3_processed.png` | `aws s3 ls --recursive` of `silver/`, `gold/` and `_runs/` | S3 |
| `09_onyxia_file_explorer.png` | Onyxia file explorer on `bigdata_project/gold/csv/by_decade` | S3 |
| `10_benchmark.png` | `benchmark.py` timings | Spark, DuckDB, pandas |
| `11_external_check.png` | Wikipedia page confirming one record found by the pipeline, for example the lowest winning grid slot | verification |

`benchmark_results.csv` is written by `src/benchmark.py`; the committed version comes from the Onyxia run.
