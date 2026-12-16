#!/usr/bin/env bash
# final_timings.sh: the timings for runtime_report.md, one command.
#   1 cold full rebuild: the Docker VM's page cache is dropped first, so the exports and the
#     lake are read from disk (Linux /proc/sys/vm/drop_caches, from a one-off privileged
#     container; the data and lake are Docker volumes inside that VM)
#   3 warm full rebuilds, then 3 warm month runs (2026-03)
# Each run's lines go to work/evidence/final/<label>.txt with the container's limits and
# the time; nothing else may run in the Spark container meanwhile, and the laptop must not
# sleep (the 15 Dec July run was frozen 14 h by standby: work/evidence/tuning/log.md).
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
out=work/evidence/final
mkdir -p "$out"

limits() {
    ./scripts/dc.sh exec -T spark sh -c 'echo "# limits: memory.max=$(cat /sys/fs/cgroup/memory.max) cpu.max=$(cat /sys/fs/cgroup/cpu.max) nproc=$(nproc)"'
}

run() {   # run <label> <pipeline args...>
    local label="$1"; shift
    {
        echo "# $label: started $(date -u +%Y-%m-%dT%H:%M:%SZ), run_pipeline.py $*"
        limits
        ./scripts/submit.sh jobs/run_pipeline.py "$@" 2>/dev/null | grep '^#' | grep -v '^#   {'
        echo "# $label: ended $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    } | tee "$out/$label.txt"
    grep -q "succeeded in" "$out/$label.txt" || { echo "$label failed; stopping" >&2; exit 1; }
}

echo "# dropping the Docker VM page cache for the cold run"
docker run --rm --privileged --user root --entrypoint sh kk05a-spark:4.1.3 \
    -c 'sync; echo 3 > /proc/sys/vm/drop_caches; grep -E "^(Cached|MemFree)" /proc/meminfo' \
    | tee "$out/cold_drop_caches.txt"
run full_cold --full
for r in 1 2 3; do run "full_warm_r$r" --full; done
for r in 1 2 3; do run "month_2026-03_warm_r$r" --month 2026-03; done
echo "# final timings done $(date -u +%Y-%m-%dT%H:%M:%SZ)"
