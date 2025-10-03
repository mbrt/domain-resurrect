#!/bin/bash

set -euo pipefail

OUT_DIR=$(mktemp -d)

go build -o mapper .
./mapper --wat-paths="data/wat-3.paths.gz" \
    --tmp="$OUT_DIR" --out="$OUT_DIR" --prefix="$(pwd)" \
    --cpuprofile="$OUT_DIR/cpu.prof" \
    "$@"

echo "Profile in $OUT_DIR/cpu.prof"
go tool pprof -http=":8081" ./mapper "$OUT_DIR/cpu.prof"
