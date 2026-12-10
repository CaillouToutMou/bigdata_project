# Evidence

Run of 7 December 2026 on Onyxia, namespace `user-a-colinet-ece`. Each screenshot shows the namespace and the date and time. The report refers to them as E01 to E11.

| File | Shows |
|---|---|
| `01_onyxia_service.png` | Onyxia "My services" page with the running vscode-pyspark service |
| `02_download_s3_upload.png` | Download, SHA-256 checks and upload of the raw files to S3 bronze |
| `04_spark_bronze_to_silver.png` | Spark job 1: row counts and quality report |
| `05_spark_ui.png` | Spark UI with the 48 completed jobs |
| `05b_spark_port_4040.png` | Spark driver running on port 4040 in the pod |
| `06_spark_silver_to_gold.png` | Spark job 2: results by decade and by circuit type |
| `07_duckdb_verification.png` | DuckDB verification: 3 checks PASS |
| `07b_duckdb_records.png` | DuckDB: records to check against Wikipedia |
| `08_s3_processed.png` | S3 listing of bronze, silver, gold and run logs |
| `09_onyxia_file_explorer.png` | Onyxia file explorer on gold/csv/by_decade |
| `10_benchmark.png` | Benchmark of Spark, DuckDB and pandas at 1x and 100x |
| `11_external_check.png` | Wikipedia, 1983 United States Grand Prix West: Watson wins from 22nd on the grid |

`benchmark_results.csv` is the file written by `src/benchmark.py` during that run.

There is no 03: the upload to S3 bronze is already shown in 02, together with the download.
