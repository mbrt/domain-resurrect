#!/bin/bash

set -euo pipefail

if [ $# -lt 1 ]; then
    echo "Usage: $0 <python script to profile>"
    exit 1
fi

source .venv/bin/activate
uv pip install py-spy

ATTACH_PID=$(pgrep -f "python3 $@" | sort -r | head -1)
sudo env PATH=$PATH py-spy record -o logs/profile.svg -p "${ATTACH_PID}"
google-chrome logs/profile.svg
