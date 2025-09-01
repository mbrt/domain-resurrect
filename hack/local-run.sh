#!/bin/bash

set -euo pipefail

SCRIPT_DIR=$(dirname "$(realpath "$0")")

# Construct a tmp wat file
OUT_DIR=$(mktemp -d)
echo "Output dir: ${OUT_DIR}"

cd "${SCRIPT_DIR}/.."
ls data/*.wat.gz | gzip -c > "$OUT_DIR/wat_files.gz"

uv run ./main.py --wat-paths="$OUT_DIR/wat_files.gz" \
    --tmp="$OUT_DIR" --out="$OUT_DIR" --prefix="$(pwd)" \
    $@
