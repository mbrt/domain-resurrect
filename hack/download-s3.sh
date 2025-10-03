#!/bin/bash

set -euo pipefail

BUCKET_NAME=${1:?}
SCRIPT_DIR=$(dirname "$(realpath "$0")")

cd "${SCRIPT_DIR}/.."


function download_objects {
    local prefix=$1
    local objects=$(aws s3api list-objects-v2 --bucket "${BUCKET_NAME}" --prefix "${prefix}" --query 'Contents[].Key' --output text)
    for obj in ${objects}; do
        local dest="data/$(dirname "${obj}")/$(basename "${obj}")"
        if [[ -f "${dest}" ]]; then
            echo "File ${dest} already exists, skipping download."
            continue
        fi
        mkdir -p "$(dirname "${dest}")"
        aws s3 cp "s3://${BUCKET_NAME}/${obj}" "${dest}"
    done
}

download_objects "out/logs/"
download_objects "out/trust/"
download_objects "out/reduce/"
