"""rollback.py: show a table's recent snapshots, or roll the table back to one of them.

    ./scripts/submit.sh jobs/rollback.py lake.curated.order_lines              # list only
    ./scripts/submit.sh jobs/rollback.py lake.curated.order_lines <snapshot_id>

Rolling back makes an earlier snapshot the current one (Iceberg procedure
rollback_to_snapshot, iceberg.apache.org/docs/1.11.0/spark-procedures/). It is a metadata
change: no data file is written or deleted, and the snapshots after it stay in the
history (until expired), so a rollback can itself be undone with set_current_snapshot.
Never run it while a pipeline run is writing the table.
"""
from __future__ import annotations

import sys

from kloudkart import tables
from kloudkart.session import build_spark


def main() -> int:
    table = sys.argv[1]
    spark = build_spark("rollback")
    history = spark.sql(f"""
        SELECT s.committed_at, s.snapshot_id, s.parent_id, s.operation,
               h.is_current_ancestor,
               s.summary['added-data-files'] AS added, s.summary['deleted-data-files'] AS deleted,
               s.summary['total-records'] AS records
        FROM {table}.snapshots s JOIN {table}.history h USING (snapshot_id)
        ORDER BY s.committed_at DESC LIMIT 8""").collect()
    for r in history:
        print(f"# {r.committed_at:%Y-%m-%d %H:%M:%S} {r.snapshot_id} parent {r.parent_id} "
              f"{r.operation:<9} added {r.added} deleted {r.deleted} records {r.records} "
              f"{'(current line)' if r.is_current_ancestor else ''}")
    print(f"# current snapshot (main branch): {tables.current_snapshot_id(spark, table)}")
    if len(sys.argv) > 2:
        target = int(sys.argv[2])
        before = history[0].snapshot_id
        result = spark.sql(f"CALL lake.system.rollback_to_snapshot('{table}', {target})").first()
        print(f"# rolled back {table}: current snapshot {result.previous_snapshot_id} -> "
              f"{result.current_snapshot_id} (latest before the call: {before}); "
              f"rows now {spark.table(table).count():,}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
