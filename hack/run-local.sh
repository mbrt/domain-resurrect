#!/bin/bash

set -euo pipefail

SCRIPT_DIR=$(dirname "$(realpath "$0")")

OUT_DIR=$(mktemp -d)
echo "Output dir: ${OUT_DIR}"

go build -o mapper .
./mapper --wat-paths="data/wat-3.paths.gz" \
    --out="$OUT_DIR/map" --prefix="$(pwd)" \
    "$@"

uv run ./reducer.py \
    --in-dir="${OUT_DIR}/map" \
    --out-dir="${OUT_DIR}/reduce" \
    --shards=4

echo "Output dir: ${OUT_DIR}"
