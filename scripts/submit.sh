#!/usr/bin/env bash
# submit.sh <script under work/> [args...]: spark-submit one of our scripts inside the
# spark container, with work/jobs on PYTHONPATH so the shared kloudkart package imports.
# Example: ./scripts/submit.sh diagnosis/diagnose.py /home/jovyan/data/dev
set -euo pipefail

if [ $# -lt 1 ]; then
    echo "usage: ./scripts/submit.sh <script path under work/> [args...]" >&2
    exit 2
fi
script="$1"; shift
exec "$(dirname "$0")/dc.sh" exec -T -e PYTHONPATH=/home/jovyan/work/jobs spark \
    spark-submit "/home/jovyan/work/$script" "$@"
