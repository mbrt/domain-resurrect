#!/bin/bash

set -euo pipefail

SCRIPT_DIR=$(dirname "$(realpath "$0")")

OUT_DIR=$(mktemp -d)
echo "Output dir: ${OUT_DIR}"

# Construct a tmp wat file
# cd "${SCRIPT_DIR}/.."
# ls data/*.wat.gz | gzip -c > "$OUT_DIR/wat_files.gz"
# 
go build -o mapper .
./mapper --wat-paths="data/wat-3.paths.gz" \
    --tmp="$OUT_DIR" --out="$OUT_DIR" --prefix="$(pwd)" \
    "$@"
# 
# uv run ./main.py --wat-paths="$OUT_DIR/wat_files.gz" \
#     --tmp="$OUT_DIR" --out="$OUT_DIR" --prefix="$(pwd)" \
#     $@
