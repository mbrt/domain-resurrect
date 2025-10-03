#!/bin/bash

set -euo pipefail

source .venv/bin/activate
uv pip install py-spy

ATTACH_PID=$(pgrep -f 'python3 ./main.py' | sort -r | head -1)
sudo env PATH=$PATH py-spy record -o logs/profile.svg -p "${ATTACH_PID}"
google-chrome logs/profile.svg
