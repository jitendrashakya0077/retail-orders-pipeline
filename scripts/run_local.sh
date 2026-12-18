#!/usr/bin/env bash
# End to end on a laptop, from an empty data directory: generate, publish, verify, test.
set -euo pipefail

cd "$(dirname "$0")/.."
export PYTHONPATH=src

python3 -m retail_pipeline.cli demo --days 3 --orders 300
python3 -m retail_pipeline.cli verify
python3 -m pytest
