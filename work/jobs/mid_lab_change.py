"""mid_lab_change.py: apply the mid-lab change request to lake.curated.order_lines.

    ./scripts/submit.sh jobs/mid_lab_change.py

  1. ADD COLUMN correction_reason (Finance: every corrected row says why); not backfilled.
  2. the partition layout in tables._PARTITION_TARGET. On 16 Dec this was
     REPLACE PARTITION FIELD months(...) WITH days(...) (analysts query the last 90 days by
     day and category); after the layout experiment (work/evidence/layout/) it is back to
     months(order_ts_corrected), so running this now leaves the layout as it is.
Both are applied by kloudkart.tables.ensure_tables (the same code every pipeline run
calls, so a fresh clone ends with the same table). Both are metadata only: this script
records the table before and after and fails if any data file was added or removed or a
new snapshot appeared. Idempotent: a second run changes nothing.
"""
from __future__ import annotations

import sys

from pyspark.sql import SparkSession

from kloudkart import tables
from kloudkart.session import build_spark

T = tables.ORDER_LINES
TAG = "before-mid-lab-change"


def describe(spark: SparkSession) -> dict:
    return {
        "snapshot": spark.sql(f"SELECT snapshot_id FROM {T}.snapshots "
                              "ORDER BY committed_at DESC LIMIT 1").first()[0],
        "files": {r.file_path for r in spark.sql(f"SELECT file_path FROM {T}.files").collect()},
        "columns": [f.name for f in spark.table(T).schema.fields],
        "partition": tables._partition_fields(spark, T),
        "rows": spark.table(T).count(),
    }


def main() -> int:
    spark = build_spark("mid-lab-change")
    before = describe(spark)
    # The table as it stood before the change, kept by a tag (never expired while it exists):
    # the "before" side for tests/mid_lab_checks.py and the rollback point.
    spark.sql(f"ALTER TABLE {T} CREATE TAG IF NOT EXISTS `{TAG}`")
    print(f"# tag {TAG} -> snapshot {before['snapshot']}")
    tables.ensure_tables(spark)
    after = describe(spark)
    for label, d in (("before", before), ("after", after)):
        print(f"# {label}: snapshot {d['snapshot']}, {len(d['files'])} data files, {d['rows']:,} rows, "
              f"partition {d['partition']}, correction_reason column "
              f"{'present' if 'correction_reason' in d['columns'] else 'absent'}")
    same = before["files"] == after["files"] and before["snapshot"] == after["snapshot"]
    print(f"# {'PASS' if same else 'FAIL'} metadata only: data files added "
          f"{len(after['files'] - before['files'])}, removed {len(before['files'] - after['files'])}; "
          f"snapshot {'unchanged' if before['snapshot'] == after['snapshot'] else 'CHANGED'}; "
          f"rows {before['rows']:,} -> {after['rows']:,}")
    spark.stop()
    return 0 if same and before["rows"] == after["rows"] else 1


if __name__ == "__main__":
    sys.exit(main())
