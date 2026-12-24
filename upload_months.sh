#!/usr/bin/env bash
# Copy TLC yellow-taxi months straight from the TLC site into our bucket.
# Usage: bash upload_months.sh 2025 2 12   (year, first month, last month)
# curl downloads, the pipe streams it into Cloud Storage: nothing is saved on this machine.
set -euo pipefail

BUCKET="tt-labs-02-cab-rides"
YEAR="$1"
FIRST="$2"
LAST="$3"

for mm in $(seq -w "$FIRST" "$LAST"); do
  m="${YEAR}-${mm}"
  url="https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_${m}.parquet"
  echo "Copying $m"
  curl -sSfL "$url" | gcloud storage cp - "gs://${BUCKET}/raw/yellow/yellow_tripdata_${m}.parquet"
done

gcloud storage ls -l "gs://${BUCKET}/raw/yellow/"
