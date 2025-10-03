#!/bin/bash

set -euxo pipefail

export AWS_REGION=us-east-1
LOG_FILE=out/logs/$(date +%Y%m%d-%H%M%S).log
TRUST_DIR=out/trust

mkdir -p out/logs
mkdir -p "${TRUST_DIR}"

# Download and prepare trust datasets
wget -O "${TRUST_DIR}/majestic_million.csv" https://downloads.majestic.com/majestic_million.csv
wget -O "${TRUST_DIR}/dangerous.txt" https://dangerous.domains/list.txt
wget -O "${TRUST_DIR}/spamdomains.txt" https://raw.githubusercontent.com/tsirolnik/spam-domains-list/refs/heads/master/spamdomains.txt
wget -O "${TRUST_DIR}/toxic.txt" https://www.stopforumspam.com/downloads/toxic_domains_whole_filtered_1000.txt
wget -O "${TRUST_DIR}/blocklist.txt" https://blocklistproject.github.io/Lists/alt-version/everything-nl.txt

uv run ./prepare_trust_dataset.py \
    --format majestic \
    --out "${TRUST_DIR}/trusted.parquet" \
    --log-file "${LOG_FILE}" \
    ${TRUST_DIR}/majestic_million.csv

uv run ./prepare_trust_dataset.py \
    --format list \
    --out "${TRUST_DIR}/untrusted.parquet" \
    --log-file "${LOG_FILE}" \
    ${TRUST_DIR}/*.txt

chmod +x ./mapper
./mapper \
    --out out/map \
    --prefix s3://commoncrawl/ \
    --wat-paths s3://commoncrawl/crawl-data/CC-MAIN-2025-38/wat.paths.gz \
    --log-file "${LOG_FILE}"

uv run ./reducer.py \
    --in-dir out/map \
    --out-dir out/reduce \
    --shards 64 \
    --untrusted "${TRUST_DIR}/untrusted.parquet" \
    --trusted "${TRUST_DIR}/trusted.parquet" \
    --log-file "${LOG_FILE}"

aws s3 cp "${LOG_FILE}" "s3://${S3_BUCKET_NAME}/out/logs/$(basename "${LOG_FILE}")"
aws s3 cp --recursive /var/log/sysstat "s3://${S3_BUCKET_NAME}/out/logs/sysstat"
aws s3 cp --recursive out/reduce "s3://${S3_BUCKET_NAME}/out/reduce"
aws s3 cp --recursive out/trust "s3://${S3_BUCKET_NAME}/out/trust"
