#!/usr/bin/env bash
# Upload the raw files, unchanged, to the bronze layer of the Onyxia bucket.
set -euo pipefail

F1DB_VERSION="${F1DB_VERSION:-v2026.23.0}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BUCKET="${KUBERNETES_NAMESPACE:?run inside the Onyxia service}"
DEST="s3://$BUCKET/bigdata_project/bronze/f1db/$F1DB_VERSION/"

echo "[$(date -u '+%F %T UTC')] namespace=$KUBERNETES_NAMESPACE uploading to $DEST"
aws s3 --profile default cp "$ROOT/data/raw/$F1DB_VERSION/" "$DEST" \
  --recursive --exclude '*' --include '*.csv'
aws s3 --profile default ls "$DEST" --human-readable --summarize
