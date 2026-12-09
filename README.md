# Does the starting grid decide Formula 1 races? — ECE Big Data project, Gr11

**Authors:** VEYRET Pierre · COLINET Alexandre

**Prerequisites:** an Onyxia `vscode-pyspark` service with the default image, which provided Spark 4.3.0 and Python 3.14 in our run, and limits `cpu: 2000m`, `memory: 2500Mi`. Spark, `uv`, the `aws` CLI and DuckDB come with the image; `src/setup_aws_profile.sh` creates the `default` S3 profile from the Onyxia credentials. Outbound access to github.com and PyPI.

**Dataset:** [F1DB](https://github.com/f1db/f1db) release `v2026.23.0`, file `f1db-csv.zip` from <https://github.com/f1db/f1db/releases/tag/v2026.23.0> · license CC BY 4.0 · downloaded 2026-12-07 · 3 CSV files kept, **4,564,283 bytes (4.56 MB)**: `f1db-races-race-results.csv` (27,797 rows), `f1db-races.csv` (1,172 races, 1950–2026), `f1db-drivers.csv` (921 drivers). Checksums in `src/SHA256SUMS`.

**Problem statement:** Has Formula 1 become more predictable from the starting grid? For every World Championship race from 1950 to 2026, we measure how often the pole-sitter wins, the grid slot of the winner and the rank correlation between grid and finishing order. We compare these by decade and by circuit type (permanent, road, street).

**S3 paths** (bucket = Onyxia namespace, `user-a-colinet-ece`):

| Layer | Path | Format |
|---|---|---|
| raw | `s3://user-a-colinet-ece/bigdata_project/bronze/f1db/v2026.23.0/` | CSV, as downloaded |
| processed | `s3://user-a-colinet-ece/bigdata_project/silver/starts/` (partitioned by `decade`), `silver/quality_report/` | Parquet, CSV |
| final | `s3://user-a-colinet-ece/bigdata_project/gold/{race_level,by_decade,by_circuit_type,by_decade_and_circuit_type,by_season}/`, CSV copies in `gold/csv/` | Parquet, CSV |
| logs | `s3://user-a-colinet-ece/bigdata_project/_runs/` | text |

**Reproduction** (in a terminal of the Onyxia service):

```bash
cd /home/onyxia/work
git clone https://github.com/CaillouToutMou/bigdata_project.git
cd bigdata_project
uv sync
bash src/run_all.sh
```

`run_all.sh` chains the steps below; each one can also be run alone from `src/`:

0. `bash setup_aws_profile.sh` creates the S3 profile if it is missing.
1. `bash download_raw.sh` downloads the release and checks the SHA-256 of the 3 files.
2. `bash upload_bronze.sh` copies them unchanged to the bronze prefix.
3. `uv run python bronze_to_silver.py` reads with explicit schemas, applies and counts the cleaning rules, writes silver.
4. `uv run python silver_to_gold.py` computes per-race metrics and the aggregates, writes gold.
5. `uv run python verify_duckdb.py` recomputes the results in DuckDB SQL from the raw CSV and compares them with the Spark output; exit code 1 on any mismatch.
6. Optional: `uv run python benchmark.py --runs 3` times Spark, DuckDB and pandas at 1× and 100× scale, written to `evidence/benchmark_results.csv`.

**Restart:** every write uses overwrite mode, so a failed run is fixed by re-running `bash src/run_all.sh` or the failed step alone. If S3 returns `ExpiredToken` or `InvalidAccessKeyId`, restart the Onyxia service to renew the credentials, run `FORCE=1 bash src/setup_aws_profile.sh`, then re-run. Run outside Onyxia without S3 by setting `export PROJECT_BASE=file:///tmp/bigdata_project` and copying `data/raw/v2026.23.0` to `/tmp/bigdata_project/bronze/f1db/`.
