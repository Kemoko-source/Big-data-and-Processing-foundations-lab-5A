#!/usr/bin/env bash
# Run one SQL statement against the lake catalog, by hand (runbook section 2).
#   ./scripts/sql.sh "SELECT * FROM lake.ops.run_log ORDER BY logged_at DESC LIMIT 20"
# Starts its own Spark driver (spark-defaults.conf: 4g), so run it only when no other Spark
# job is running (runbook section 1). About 10 s.
# --master local[4]: the same as the pipeline (session.py), matching the 4-CPU quota.
# catalogImplementation=in-memory: no Hive metastore, so spark-sql writes no metastore_db
# or spark-warehouse folder; the lake catalog comes from spark-defaults.conf as usual.
set -euo pipefail
export MSYS_NO_PATHCONV=1   # Git Bash: keep container paths as they are

if [ $# -ne 1 ]; then
    echo 'usage: ./scripts/sql.sh "<one SQL statement>"' >&2
    exit 2
fi
exec "$(dirname "$0")/dc.sh" exec -T -w /tmp spark spark-sql --master 'local[4]' \
    --conf spark.sql.catalogImplementation=in-memory -S -e "$1" 2> >(grep -v -e WARN -e "log4j" -e "setLogLevel" >&2)
