#!/bin/bash

set -euo pipefail

uv tool run --with 'glances[web]' glances
