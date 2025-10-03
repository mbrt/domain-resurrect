#!/bin/bash

set -euo pipefail

ROOT_DIR=$(dirname "$(dirname "$(realpath "$0")")")

cd "${ROOT_DIR}"

# Map
go run . --out=testdata/map \
    --prefix=$(pwd)/testdata \
    --tmp=testdata/map \
    --wat-paths=testdata/data/wat.paths.gz

# Reduce
uv run ./reducer-small.py \
    --in-dir testdata/map \
    --out-dir testdata/reduce
