#!/bin/bash

set -euo pipefail

BUCKET_NAME=${1:?}
SCRIPT_DIR=$(dirname "$(realpath "$0")")

cd "${SCRIPT_DIR}/.."


function download_objects {
    for obj in ${OBJECTS}; do
        local dest="data/$(dirname "${obj}")/$(basename "${obj}")"
        if [[ -f "${dest}" ]]; then
            echo "File ${dest} already exists, skipping download."
            continue
        fi
        mkdir -p "$(dirname "${dest}")"
        aws s3 cp "s3://${BUCKET_NAME}/${obj}" "${dest}"
    done
}

OBJECTS=$(aws s3api list-objects-v2 --bucket "${BUCKET_NAME}" --prefix out/logs/ --query 'Contents[].Key' --output text)
download_objects

OBJECTS=$(aws s3api list-objects-v2 --bucket "${BUCKET_NAME}" --prefix out/trust/ --query 'Contents[].Key' --output text)
download_objects

OBJECTS=$(aws s3api list-objects-v2 --bucket "${BUCKET_NAME}" --prefix out/reduce/ --query 'Contents[].Key' --output text)
download_objects
