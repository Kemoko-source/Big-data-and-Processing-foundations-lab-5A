"""Single-month reprocess vs full rebuild: same rows, and no other month touched.

    month_vs_full.py snapshot <json>
        Record the current snapshot id of events, order_lines, quarantine and the two
        promotion tables.
    month_vs_full.py snapshot-full <json>
        The same, but first check that the tables come from a full rebuild: the latest run
        in lake.ops.run_log must be a full run whose four stages all succeeded. Otherwise
        the "full rebuild" snapshots would be some month run's, and the test would compare
        a month run with itself. Records that run's run_id too.
    month_vs_full.py compare <YYYY-MM> <full.json> <before.json>
        After `run_pipeline.py --month YYYY-MM`, compare that month with the full rebuild:
          1. contents: rows of month M now vs rows of month M in the full-rebuild snapshot
             (<full.json>), every column except run_id, EXCEPT ALL both ways (so a duplicate
             row counts too). Both differences must be 0.
          2. isolation: every data file the month run added or removed (now vs <before.json>,
             the snapshot just before the month run) is in a month-M partition; for
             quarantine, in the events or order_lines partition of month M.
          3. promotion tables: promotion_windows and promotion_performance hold every
             promotion, not one month, and are rewritten whole by every run (74 and 370
             rows), so the whole table is compared (contents check as in 1) and there is no
             isolation check.
        Prints PASS or FAIL per check; exits 1 on any FAIL.

Driven by scripts/month_vs_full.sh. Iceberg time travel: DataFrameReader option
versionAsOf (Spark 4.1.3 docs, /docs/4.1.3/sql-ref-syntax-qry-select-time-travel.html).
"""
from __future__ import annotations

import datetime as dt
import json
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart import tables
from kloudkart.events import month_bounds
from kloudkart.session import build_spark

# table -> (time column that decides the month, extra filter for quarantine rows)
TIME_COLUMN = {tables.EVENTS: "event_ts", tables.ORDER_LINES: "order_ts_corrected",
               tables.QUARANTINE: "period_ts"}
QUARANTINE_SOURCES = ("events", "order_lines", "corrections")
WHOLE_TABLES = (tables.PROMOTION_WINDOWS, tables.PROMOTION_PERFORMANCE)


def at(spark: SparkSession, table: str, snapshot: int | None) -> DataFrame:
    reader = spark.read
    if snapshot is not None:
        reader = reader.option("versionAsOf", snapshot)
    return reader.table(table)


def month_rows(df: DataFrame, table: str, month: dt.date) -> DataFrame:
    start, end = month_bounds(month)
    column = F.col(TIME_COLUMN[table])
    df = df.filter((column >= F.lit(start)) & (column < F.lit(end)))
    if table == tables.QUARANTINE:
        df = df.filter(F.col("source_table").isin(*QUARANTINE_SOURCES))
    return df.drop("run_id")


def month_index(month: dt.date) -> int:
    """Iceberg months() partition value: months since January 1970."""
    return (month.year - 1970) * 12 + month.month - 1


def files(spark: SparkSession, table: str, snapshot: int | None) -> DataFrame:
    return at(spark, f"{table}.files", snapshot).select("file_path", "partition")


def main() -> int:
    spark = build_spark("month-vs-full")
    mode = sys.argv[1]
    if mode in ("snapshot", "snapshot-full"):
        ids = {t: tables.current_snapshot_id(spark, t) for t in (*TIME_COLUMN, *WHOLE_TABLES)}
        if mode == "snapshot-full":
            last = spark.sql(f"""
                SELECT run_id, mode, count_if(status = 'succeeded') AS ok
                FROM {tables.RUN_LOG}
                WHERE run_id = (SELECT max_by(run_id, logged_at) FROM {tables.RUN_LOG})
                GROUP BY run_id, mode""").first()
            if last is None or last.mode != "full" or last.ok != 4:
                print(f"# FAIL setup: the latest run is {last and (last.run_id, last.mode)}, "
                      "not a full rebuild with 4 succeeded stages; run "
                      "run_pipeline.py --full first, or KEEP_FULL=1 to reuse saved snapshots")
                spark.stop()
                return 1
            ids["full_run_id"] = last.run_id
        with open(sys.argv[2], "w") as out:
            json.dump(ids, out, indent=1)
        print(f"# snapshots {ids}")
        spark.stop()
        return 0

    month = dt.date.fromisoformat(sys.argv[2] + "-01")
    full = json.load(open(sys.argv[3]))
    before = json.load(open(sys.argv[4]))
    failed = False
    print(f"# month {month:%Y-%m} vs full rebuild snapshots {full}")
    missing = [t for t in (*TIME_COLUMN, *WHOLE_TABLES) if t not in full or t not in before]
    if missing:
        print(f"# FAIL setup: no saved snapshot for {missing}; rerun without KEEP_FULL")
        spark.stop()
        return 1
    for table in TIME_COLUMN:
        now = month_rows(at(spark, table, None), table, month)
        then = month_rows(at(spark, table, full[table]), table, month)
        rows_now, rows_then = now.count(), then.count()
        only_now = now.exceptAll(then).count()
        only_then = then.exceptAll(now).count()
        ok = only_now == 0 and only_then == 0 and rows_now == rows_then
        failed |= not ok
        print(f"# {'PASS' if ok else 'FAIL'} contents {table}: month run {rows_now:,} rows, "
              f"full rebuild {rows_then:,} rows; only in month run {only_now:,}, "
              f"only in full rebuild {only_then:,}")

        old, new = files(spark, table, before[table]), files(spark, table, None)
        changed = new.join(old, "file_path", "left_anti").withColumn("change", F.lit("added")) \
            .unionByName(old.join(new, "file_path", "left_anti").withColumn("change", F.lit("removed")))
        # A file's month: its month partition value, or (order_lines after the mid-lab
        # partition change) the month of its day partition value; files of the old layout
        # have a NULL day field and files of the new one a NULL month field.
        names = changed.schema["partition"].dataType.names
        month_field = [f for f in names if f.endswith("_month")][0]
        day_field = next((f for f in names if f.endswith("_day")), None)
        file_month = F.col(f"partition.{month_field}")
        if day_field is not None:
            day = F.col(f"partition.{day_field}")
            file_month = F.coalesce(file_month, (F.year(day) - 1970) * 12 + F.month(day) - 1)
        outside = file_month != month_index(month)
        if table == tables.QUARANTINE:
            outside = outside | ~F.col("partition.source_table").isin(*QUARANTINE_SOURCES)
        n_changed = changed.count()
        n_outside = changed.filter(outside).count()
        # A month with rows must have been rewritten (n_changed > 0); a month with no rows in
        # this table (e.g. no quarantined events) correctly changes no file at all.
        ok = n_outside == 0 and (n_changed > 0 or rows_now == 0)
        failed |= not ok
        print(f"# {'PASS' if ok else 'FAIL'} isolation {table}: {n_changed} data files added or "
              f"removed, {n_outside} of them outside month {month:%Y-%m}")
    for table in WHOLE_TABLES:
        now, then = at(spark, table, None).drop("run_id"), at(spark, table, full[table]).drop("run_id")
        rows_now, rows_then = now.count(), then.count()
        only_now, only_then = now.exceptAll(then).count(), then.exceptAll(now).count()
        ok = only_now == 0 and only_then == 0 and rows_now == rows_then
        failed |= not ok
        print(f"# {'PASS' if ok else 'FAIL'} contents {table} (whole table): month run "
              f"{rows_now:,} rows, full rebuild {rows_then:,} rows; only in month run "
              f"{only_now:,}, only in full rebuild {only_then:,}")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
