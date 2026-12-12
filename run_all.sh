#!/bin/sh
# Repeats every run and rebuilds every output in results/.
set -e
cd "$(dirname "$0")"
python -m pytest -q -p no:cacheprovider tests third_party/raft-py/tests
python experiments/runner.py
python experiments/analyse.py > /dev/null
python experiments/example_trace.py > /dev/null
python experiments/example_trace.py --crash > /dev/null
echo "outputs in results/"
