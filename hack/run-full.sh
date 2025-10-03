#!/bin/bash

set -euxo pipefail

chmod +x ./mapper

export AWS_REGION=us-east-1

mkdir -p out/logs
LOG_FILE=out/logs/$(date +%Y%m%d-%H%M%S).log

./mapper \
    --out out/map --tmp out/map \
    --prefix s3://commoncrawl/ \
    --wat-paths s3://commoncrawl/crawl-data/CC-MAIN-2025-33/wat.paths.gz \
    --log-file "${LOG_FILE}"

uv run ./reducer.py \
    --in-dir out/map \
    --out-dir out/reduce \
    --log-file "${LOG_FILE}"

aws s3 cp --recursive out/reduce "s3://${S3_BUCKET_NAME}/out/reduce"
aws s3 cp "${LOG_FILE}" "s3://${S3_BUCKET_NAME}/out/logs/$(basename "${LOG_FILE}")"
