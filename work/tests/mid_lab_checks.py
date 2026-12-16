"""The four checks after the mid-lab change (DE05 lab reference, "The mid-lab change request").

    ./scripts/submit.sh tests/mid_lab_checks.py <tag>      # tag = snapshot from before the change

Run after jobs/mid_lab_change.py and a month run that wrote files in the new layout.
  1. a 90-day query by day and category that spans both layouts gives the same answer as
     the same query on the tagged snapshot from before the change (EXCEPT ALL both ways)
  2. older files show NULL for the new partition field (and newer ones NULL for the old)
  3. row count unchanged against the tagged snapshot; correction_reason set only on
     corrected lines
  4. (maintenance with two layouts: run jobs/maintenance.py afterwards; not in this script)
Aggregates only are printed.
"""
from __future__ import annotations

import sys

from pyspark.sql import functions as F

from kloudkart import tables
from kloudkart.session import build_spark

T = tables.ORDER_LINES
QUERY = """
    SELECT date(order_ts_corrected) AS day, category,
           count(*) AS lines, count(DISTINCT order_id) AS orders,
           sum(quantity * unit_price_ghs - discount_ghs) AS net_ghs
    FROM {source}
    WHERE order_ts_corrected >= TIMESTAMP '2026-07-03 00:00:00'
      AND order_ts_corrected <  TIMESTAMP '2026-10-01 00:00:00'
      AND status <> 'cancelled'
    GROUP BY 1, 2"""


def main() -> int:
    tag = sys.argv[1]
    spark = build_spark("mid-lab-checks")
    failed = False

    now = spark.sql(QUERY.format(source=T))
    then = spark.sql(QUERY.format(source=f"{T} VERSION AS OF '{tag}'"))
    n, d1, d2 = now.count(), now.exceptAll(then).count(), then.exceptAll(now).count()
    ok = d1 == 0 and d2 == 0 and n > 0
    failed |= not ok
    totals = now.agg(F.sum("lines"), F.sum("net_ghs")).first()
    print(f"# {'PASS' if ok else 'FAIL'} 1. last 90 days (3 Jul to 30 Sep 2026) by day and category, "
          f"across both layouts: {n:,} day x category rows, {totals[0]:,} lines, net {totals[1]:,} GHS; "
          f"differences vs tag {tag}: {d1} and {d2}")

    files = spark.sql(f"""
        SELECT spec_id,
               partition.order_ts_corrected_month IS NULL AS month_null,
               partition.order_ts_corrected_day IS NULL AS day_null,
               count(*) AS files,
               min(coalesce(date_format(partition.order_ts_corrected_day, 'yyyy-MM-dd'),
                   CAST(partition.order_ts_corrected_month AS STRING))) AS first_value,
               max(coalesce(date_format(partition.order_ts_corrected_day, 'yyyy-MM-dd'),
                   CAST(partition.order_ts_corrected_month AS STRING))) AS last_value
        FROM {T}.files GROUP BY 1, 2, 3 ORDER BY 1""").collect()
    for r in files:
        print(f"#    files: spec {r.spec_id}, month field NULL={r.month_null}, day field NULL={r.day_null}: "
              f"{r.files} files, partition values {r.first_value} .. {r.last_value}")
    ok = (len(files) == 2 and any(r.spec_id == 0 and r.day_null and not r.month_null for r in files)
          and any(r.spec_id > 0 and r.month_null and not r.day_null for r in files))
    failed |= not ok
    print(f"# {'PASS' if ok else 'FAIL'} 2. old files: NULL day field; new files: NULL month field")

    rows_now = spark.table(T).count()
    rows_then = spark.sql(f"SELECT count(*) FROM {T} VERSION AS OF '{tag}'").first()[0]
    reasons = spark.table(T).agg(
        F.count_if(F.col("correction_reason").isNotNull()).alias("with_reason"),
        F.count_if(F.col("corrected_on").isNotNull()).alias("corrected"),
        F.count_if(F.col("correction_reason").isNotNull() & F.col("corrected_on").isNull()).alias("bad")).first()
    ok = rows_now == rows_then and reasons.bad == 0
    failed |= not ok
    print(f"# {'PASS' if ok else 'FAIL'} 3. rows {rows_now:,} now vs {rows_then:,} at tag; "
          f"{reasons.corrected:,} corrected lines, {reasons.with_reason:,} with a correction_reason "
          f"(the others were corrected before the change and fill on their month's next run), "
          f"{reasons.bad} reasons on uncorrected lines")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
