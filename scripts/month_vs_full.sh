#!/usr/bin/env bash
# month_vs_full.sh <YYYY-MM>...: run straight after a full rebuild (checked: the latest run in
# run_log must be a full one), or with KEEP_FULL=1. For each month: reprocess it
# alone, then check it equals the full rebuild's rows and touched no other month
# (work/tests/month_vs_full.py). Output: work/evidence/tests/month_vs_full_<months>.txt
# KEEP_FULL=1 compares against the full-rebuild snapshots saved by an earlier run.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
[ $# -ge 1 ] || { echo "usage: ./scripts/month_vs_full.sh <YYYY-MM>..." >&2; exit 2; }

state=/home/jovyan/work/evidence/tests
mkdir -p work/evidence/tests
log="work/evidence/tests/month_vs_full_$(IFS=_; echo "$*").txt"
# The full-rebuild snapshots, taken before the log is opened so that a refused setup does not
# overwrite an earlier result. KEEP_FULL=1 reuses the ones saved by an earlier run of this
# script (the tables may have been rewritten by month runs since the full rebuild).
if [ "${KEEP_FULL:-0}" = 1 ] && [ -f work/evidence/tests/snapshots_full.json ]; then
    setup="# full-rebuild snapshots reused: $(tr -d '\n ' < work/evidence/tests/snapshots_full.json)"
else
    if ! setup=$(./scripts/submit.sh tests/month_vs_full.py snapshot-full "$state/snapshots_full.json" 2>/dev/null | grep '^#'); then
        echo "$setup" >&2
        exit 1
    fi
fi
{
    status=0
    echo "# $(date -u +%Y-%m-%dT%H:%M:%SZ) month_vs_full.sh $*"
    echo "$setup"
    for month in "$@"; do
        ./scripts/submit.sh tests/month_vs_full.py snapshot "$state/snapshots_before.json" 2>/dev/null | grep '^#'
        ./scripts/submit.sh jobs/run_pipeline.py --month "$month" 2>/dev/null | grep '^#'
        ./scripts/submit.sh tests/month_vs_full.py compare "$month" \
            "$state/snapshots_full.json" "$state/snapshots_before.json" 2>/dev/null | grep '^#' \
            || status=1
    done
    echo "# overall: $([ $status -eq 0 ] && echo PASS || echo FAIL)"
} | tee "$log"
grep -q "^# overall: PASS" "$log"   # the block above runs in a subshell: read its verdict
