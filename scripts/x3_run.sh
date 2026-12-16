#!/usr/bin/env bash
# x3_run.sh: the measured 3x run (runtime_report.md, ADR-001).
#   1 full rebuild, then 1 month run (2026-03), over the 3x history in data/history_x3
#   (made by work/tools/generate_x3.py). `./scripts/x3_run.sh month` runs only the month run.
# The catalog `lake` points at a separate warehouse, lake/warehouse_x3, for these runs only
# (--conf on the command line), so the curated tables Adwoa queries are never touched. That
# is the only setting changed; memory, cores and every tuning setting are as for the 1x runs.
# Each run's lines go to work/evidence/x3/<label>.txt with the container's limits and the
# time. Nothing else may run in the Spark container meanwhile.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
out=work/evidence/x3
mkdir -p "$out"

limits() {
    ./scripts/dc.sh exec -T spark sh -c 'echo "# limits: memory.max=$(cat /sys/fs/cgroup/memory.max) cpu.max=$(cat /sys/fs/cgroup/cpu.max) nproc=$(nproc)"'
}

run() {   # run <label> <pipeline args...>
    local label="$1"; shift
    {
        echo "# $label: started $(date -u +%Y-%m-%dT%H:%M:%SZ), run_pipeline.py $* (warehouse_x3)"
        limits
        ./scripts/dc.sh exec -T -e PYTHONPATH=/home/jovyan/work/jobs spark \
            spark-submit --conf spark.sql.catalog.lake.warehouse=/home/jovyan/lake/warehouse_x3 \
            /home/jovyan/work/jobs/run_pipeline.py --data /home/jovyan/data/history_x3 "$@" \
            2>"$out/$label.stderr.log" | grep '^#' | grep -v '^#   {'
        echo "# $label: ended $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    } | tee "$out/$label.txt"
    grep -q "succeeded in" "$out/$label.txt" || { echo "$label failed; stopping" >&2; exit 1; }
}

case "${1:-all}" in   # x3_run.sh [all|month]: month = only the month run, after a full one
    all)   run full_x3 --full; run month_2026-03_x3 --month 2026-03 ;;
    month) run month_2026-03_x3 --month 2026-03 ;;
    *)     echo "usage: ./scripts/x3_run.sh [all|month]" >&2; exit 2 ;;
esac
echo "# 3x runs done $(date -u +%Y-%m-%dT%H:%M:%SZ)"
