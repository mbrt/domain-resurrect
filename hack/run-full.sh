#!/bin/bash

set -euxo pipefail

chmod +x ./mapper

export AWS_REGION=us-east-1

./mapper \
    --out out/map --tmp out/map \
    --prefix s3://commoncrawl/ \
    --wat-paths s3://commoncrawl/crawl-data/CC-MAIN-2025-33/wat.paths.gz

uv run ./reducer.py \
    --in-dir out/map \
    --out-dir out/reduce

aws s3 cp --recursive out/reduce s3://$S3_BUCKET_NAME/out/reduce
