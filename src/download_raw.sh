#!/usr/bin/env bash
# Download the F1DB CSV release and keep the 3 files used by the pipeline (4.56 MB in total).
# The release is immutable: the checksums below prove the data is byte-identical to ours.
set -euo pipefail

F1DB_VERSION="${F1DB_VERSION:-v2026.23.0}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
RAW_DIR="$ROOT/data/raw/$F1DB_VERSION"
URL="https://github.com/f1db/f1db/releases/download/$F1DB_VERSION/f1db-csv.zip"

mkdir -p "$RAW_DIR"
echo "[$(date -u '+%F %T UTC')] downloading $URL"
curl -fsSL -o "$RAW_DIR/f1db-csv.zip" "$URL"
unzip -o -q "$RAW_DIR/f1db-csv.zip" \
  f1db-races-race-results.csv f1db-races.csv f1db-drivers.csv -d "$RAW_DIR"
rm "$RAW_DIR/f1db-csv.zip"

cd "$RAW_DIR"
if command -v sha256sum >/dev/null; then
  sha256sum -c "$ROOT/src/SHA256SUMS"
else
  shasum -a 256 -c "$ROOT/src/SHA256SUMS"   # macOS
fi
ls -l
echo "total bytes: $(cat ./*.csv | wc -c)"
