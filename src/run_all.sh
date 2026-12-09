#!/usr/bin/env bash
# Full pipeline. Each step is idempotent (overwrite mode): re-run the whole script,
# or any single line, after a failure. A log copy is uploaded to S3 under _runs/.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BUCKET="${KUBERNETES_NAMESPACE:?run inside the Onyxia service}"
RUN_ID="$(date -u '+%Y%m%dT%H%M%SZ')"
LOG="$ROOT/data/run_$RUN_ID.log"
mkdir -p "$ROOT/data"
cd "$ROOT/src"

{
  echo "=== run $RUN_ID namespace=$KUBERNETES_NAMESPACE host=$(hostname)"
  bash setup_aws_profile.sh
  bash download_raw.sh
  bash upload_bronze.sh
  uv run python bronze_to_silver.py
  uv run python silver_to_gold.py
  uv run python verify_duckdb.py
  aws s3 --profile default ls "s3://$BUCKET/bigdata_project/" --recursive --human-readable --summarize
  echo "=== run $RUN_ID finished $(date -u '+%F %T UTC')"
} 2>&1 | grep -vE 'WARN|log4j|setLogLevel' | tee "$LOG"

aws s3 --profile default cp "$LOG" "s3://$BUCKET/bigdata_project/_runs/run_$RUN_ID.log"
