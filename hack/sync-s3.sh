#!/bin/bash

set -euo pipefail

BUCKET_NAME=${1:?}
SCRIPT_DIR=$(dirname "$(realpath "$0")")

cd "${SCRIPT_DIR}/.."

for i in $(seq 0 31); do
    fname=part_${i}.parquet
    if [ -f "data/out/map/${fname}" ]; then
        echo "data/out/map/${fname} already exists, skipping"
        continue
    fi
    aws s3 cp "s3://${BUCKET_NAME}/out/map/${fname}" "data/out/map/${fname}"
done
