#!/usr/bin/env bash
# Rehearsal of runbook section 2 "Stop" and 4.1 (16 Dec, before drill 1): start a month
# run, stop it mid-run with the runbook's pkill, then check run_log, snapshots and processes.
# Usage: ./scripts/stop_rehearsal.sh [seconds before the stop, default 45]
set -uo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
say() { echo "# $(date -u +%H:%M:%S) $*"; }
pat=org.apache.spark.deploy.SparkSubmit
say "before: running jobs (expect none):"; ./scripts/dc.sh exec -T spark pgrep -af $pat | cut -c1-80
say "before: current snapshots (main):"
./scripts/sql.sh "SELECT 'events', snapshot_id FROM lake.curated.events.refs WHERE name='main' UNION ALL SELECT 'quarantine', snapshot_id FROM lake.curated.quarantine.refs WHERE name='main' UNION ALL SELECT 'order_lines', snapshot_id FROM lake.curated.order_lines.refs WHERE name='main'"
start_utc=$(date -u "+%Y-%m-%d %H:%M:%S"); say "start: run_pipeline.py --month 2026-03"
./scripts/submit.sh jobs/run_pipeline.py --month 2026-03 > "work/evidence/drills/rehearsal_stopped_run_${1:-45}s.txt" 2>&1 &
submit_pid=$!
sleep "${1:-45}"
stop_utc=$(date -u -d "+5 seconds" "+%Y-%m-%d %H:%M:%S"); say "stop: pkill -f $pat"
./scripts/dc.sh exec -T spark pkill -f $pat; echo "pkill exit $?"
wait $submit_pid; say "submit.sh exited with $?"
sleep 3
say "after: running jobs (expect none):"; ./scripts/dc.sh exec -T spark pgrep -af $pat | cut -c1-80
say "after: last output of the stopped run:"; grep "^#" "work/evidence/drills/rehearsal_stopped_run_${1:-45}s.txt" | tail -5
say "after: stages started and never ended:"
./scripts/sql.sh "SELECT s.run_id, s.stage, s.mode, s.month, s.logged_at FROM lake.ops.run_log s WHERE s.status = 'started' AND NOT EXISTS (SELECT 1 FROM lake.ops.run_log e WHERE e.run_id = s.run_id AND e.stage = s.stage AND e.status IN ('succeeded', 'failed'))"
say "after: current snapshots (main):"
./scripts/sql.sh "SELECT 'events', snapshot_id FROM lake.curated.events.refs WHERE name='main' UNION ALL SELECT 'quarantine', snapshot_id FROM lake.curated.quarantine.refs WHERE name='main' UNION ALL SELECT 'order_lines', snapshot_id FROM lake.curated.order_lines.refs WHERE name='main'"
say "recover: re-run the same command"
./scripts/submit.sh jobs/run_pipeline.py --month 2026-03 2>/dev/null | grep "^# \(run\|stage\)"
say "re-run exit ${PIPESTATUS[0]}"
say "files written to the warehouse by the stopped run (orphans if not in a snapshot):"
./scripts/dc.sh exec -T spark sh -c "find /home/jovyan/lake/warehouse/curated -type f -name '*.parquet' -newermt '$start_utc' ! -newermt '$stop_utc' | wc -l"
