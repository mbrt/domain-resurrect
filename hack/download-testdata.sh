#!/bin/bash

set -euo pipefail

# Parameters
INDEX_NAME=CC-MAIN-2025-33
LIMIT=3

PREFIX=https://data.commoncrawl.org
WAT_PATHS_URL="${PREFIX}/crawl-data/${INDEX_NAME}/wat.paths.gz"

ROOT_DIR=$(dirname "$(dirname "$(realpath "$0")")")
cd "${ROOT_DIR}"

# Get the paths
mkdir -p data
wget -O data/wat.paths.gz "${WAT_PATHS_URL}"
WAT_PATHS=$(gunzip -c data/wat.paths.gz | head -n "${LIMIT}") || true
echo "Using the following WAT paths:"
echo "${WAT_PATHS}"

cd data
for WAT_PATH in ${WAT_PATHS}; do
    echo "Downloading WAT path: ${WAT_PATH}"
    wget "${PREFIX}/${WAT_PATH}"
done

# Generate the testdata
mkdir -p "${ROOT_DIR}/testdata/data"
cd "${ROOT_DIR}/testdata/data"

gunzip -c ${ROOT_DIR}/data/*000.warc.wat.gz \
    | head -n 3000 \
    | split -l 1000 -d --additional-suffix=.warc.wat - "${INDEX_NAME}-" || true

# gzip the files
for f in *.warc.wat; do
    gzip "$f"
done

# build the index
cd ..
ls data/*.warc.wat.gz | gzip -c > data/wat.paths.gz
