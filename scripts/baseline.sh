#!/usr/bin/env bash
# Run the analyst's Pandas script, unmodified, in the course's "pandas" service
# (2 CPUs, 2 GB, no swap) and record what the measurement report needs.
#
#   ./scripts/baseline.sh <data folder in the container> <label>
#   ./scripts/baseline.sh /home/jovyan/data/history history_full
#   ./scripts/baseline.sh /home/jovyan/lake/scratch/baseline/months_03 months_03
#
# Output: work/evidence/baseline/<label>.txt with the script's own output, the exit code
# (137 = killed by the kernel for running out of memory), wall time, and the container
# cgroup's memory.peak / memory.max / memory.events (cgroup v2: see the kernel's
# Documentation/admin-guide/cgroup-v2.rst). The report CSV goes to
# work/evidence/baseline/<label>.csv when the script finishes.
set -euo pipefail
export MSYS_NO_PATHCONV=1

data="${1:?usage: baseline.sh <data folder in the container> <label>}"
label="${2:?usage: baseline.sh <data folder in the container> <label>}"
root="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$root/work/evidence/baseline"
out="$root/work/evidence/baseline/$label.txt"

"$root/scripts/dc.sh" --profile baseline run --rm -T --entrypoint bash pandas -c '
    cg=/sys/fs/cgroup
    echo "# Pandas baseline: data=$1"
    echo "# started $(date -u "+%Y-%m-%d %H:%M:%S UTC")"
    echo "# limits: memory.max=$(cat $cg/memory.max) memory.swap.max=$(cat $cg/memory.swap.max) cpu.max=$(cat $cg/cpu.max)"
    echo "# python $(python -c "import sys, pandas, pyarrow; print(sys.version.split()[0], \"pandas\", pandas.__version__, \"pyarrow\", pyarrow.__version__)")"
    # The launcher runs the script as a child, then reports its exit code, wall time and
    # peak resident memory (getrusage RUSAGE_CHILDREN ru_maxrss, in KiB on Linux), which
    # the kernel still reports for a child it killed.
    set +e
    python - "$1" "/home/jovyan/work/evidence/baseline/$2.csv" <<"PY"
import resource, subprocess, sys, time
start = time.monotonic()
rc = subprocess.call([sys.executable, "/home/jovyan/baseline/analyst_promo_report.py",
                      "--data", sys.argv[1], "--out", sys.argv[2]])
wall = time.monotonic() - start
rss = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss * 1024
code = 128 - rc if rc < 0 else rc   # killed by signal 9 -> 137, as a shell reports it
print(f"# exit code: {code}" + (" (killed by signal %d)" % -rc if rc < 0 else ""))
print(f"# wall time: {wall:.1f} s")
print(f"# peak RSS of the script: {rss} bytes ({rss / 2**30:.2f} GiB)")
PY
    set -e
    echo "# container memory.peak (includes page cache): $(cat $cg/memory.peak) bytes ($(python -c "print(f\"{$(cat $cg/memory.peak) / 2**30:.2f} GiB\")"))"
    echo "# memory.events: $(tr "\n" " " < $cg/memory.events)"
' bash "$data" "$label" 2>&1 | tee "$out"
