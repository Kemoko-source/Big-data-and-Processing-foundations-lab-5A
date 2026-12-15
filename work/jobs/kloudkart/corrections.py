"""Corrections stage: Finance's corrections -> MERGE into lake.curated.order_lines.

Rules (data_findings.md, "Finance correction rows that cannot be applied as written"):
  - the CSV is read with an explicit schema, PERMISSIVE; a line that does not parse goes
    to quarantine as unparseable_row (0 today, D31, D32)
  - a correction SETS the line's discount (never adds to it): discount_ghs becomes
    correct_discount_ghs, corrected_on its raised_on; discount_exported_ghs keeps the
    exported value. Before/after: the order_lines snapshot before the MERGE (time travel)
  - the same line listed more than once with the same value: applied once, the extra
    rows to quarantine as duplicate_correction (2 today, D34, D44)
  - the same line with two different values: the run FAILS (0 today, D34); a guess
    between Finance's two values would be silent
  - an order in no export: order_not_in_export (5 today, D33, D44); an exported order
    without that line number: line_not_in_export (0 today); a negative discount or one
    above the line's gross: invalid_correction (0 today, D35)
  - every correction row in scope is applied or quarantined: checked, or the run fails

Runs after order_lines: order_lines writes discount_ghs as exported, so in a month run
this stage must run too (the driver's default runs every stage). Month M = the month of
the corrected line's order_ts_corrected; corrections that match no line are dated by
raised_on.
"""
from __future__ import annotations

import datetime as dt
import time
from pathlib import Path

from pyspark.sql import Column, SparkSession, Window
from pyspark.sql import functions as F

from kloudkart import tables
from kloudkart.events import PipelineCheckError, month_bounds
from kloudkart.sources import CORRECTIONS_SCHEMA, read_csv_permissive

KEY = ["order_id", "line_no"]


def run(spark: SparkSession, root: Path, month: dt.date | None, run_id: str) -> dict:
    """Apply Finance's corrections for the whole history (month None) or one month."""
    started = time.time()
    path = root / "corrections" / "finance_corrections.csv"
    raw = read_csv_permissive(spark, path, CORRECTIONS_SCHEMA)
    payload_columns = [f.name for f in CORRECTIONS_SCHEMA.fields if f.name != "_corrupt"]

    lines = spark.table(tables.ORDER_LINES).select(
        *KEY, "order_ts_corrected",
        (F.col("unit_price_ghs") * F.col("quantity")).alias("gross_ghs"))
    orders = lines.select("order_id").distinct().withColumn("order_known", F.lit(True))

    rows = (raw.join(lines, KEY, "left")
               .join(orders, "order_id", "left"))
    # The same line listed more than once: number the copies; any second distinct value fails.
    same_line = Window.partitionBy(*KEY).orderBy("raised_on", "source_file")
    rows = (rows.withColumn("copy_no", F.row_number().over(same_line))
                .withColumn("values_for_line",
                            F.size(F.collect_set("correct_discount_ghs").over(
                                Window.partitionBy(*KEY)))))
    value = F.col("correct_discount_ghs")
    reason = (F.when(F.col("_corrupt").isNotNull(), "unparseable_row")
              .when(F.col("order_known").isNull(), "order_not_in_export")
              .when(F.col("order_ts_corrected").isNull(), "line_not_in_export")
              .when(value.isNull() | (value < 0) | (value > F.col("gross_ghs")), "invalid_correction")
              .when(F.col("copy_no") > 1, "duplicate_correction"))
    rows = (rows.withColumn("reason", reason)
                .withColumn("period_ts", F.coalesce(F.col("order_ts_corrected"),
                                                    F.col("raised_on").cast("timestamp"))))

    if month is None:
        overwrite_quarantine: Column = F.col("source_table") == "corrections"
        in_month: Column = F.lit(True)
    else:
        start, end = month_bounds(month)
        in_month = (F.col("period_ts") >= F.lit(start)) & (F.col("period_ts") < F.lit(end))
        overwrite_quarantine = (F.col("source_table") == "corrections") & in_month
    rows = rows.filter(in_month).cache()

    conflicts = rows.filter((F.col("values_for_line") > 1) & F.col("_corrupt").isNull()) \
                    .select(*KEY).distinct().limit(10).collect()
    if conflicts:
        rows.unpersist()
        raise PipelineCheckError(
            "Finance gives two different corrected discounts for the same line, e.g. "
            f"{[(r.order_id, r.line_no) for r in conflicts]}: ask Finance which is right; "
            "nothing was applied")

    in_scope = rows.count()
    # The rows to apply are copied out as a standalone DataFrame (at most a few thousand rows):
    # they were found by joining order_lines, and Spark 4.1.3 cannot plan a MERGE whose
    # source still refers to the target table ("No plan for TableReference").
    to_apply = rows.filter(F.col("reason").isNull()).select(*KEY, "correct_discount_ghs", "raised_on")
    apply = spark.createDataFrame(to_apply.collect(), to_apply.schema)
    applied = apply.count()
    rejected = rows.filter(F.col("reason").isNotNull()).select(
        F.lit("corrections").alias("source_table"), "reason", F.lit(None).cast("string").alias("detail"),
        F.concat_ws(":", "order_id", F.col("line_no").cast("string")).alias("record_key"),
        "period_ts",
        F.when(F.col("_corrupt").isNotNull(), F.to_json(F.struct(F.col("_corrupt").alias("raw_line"))))
         .otherwise(F.to_json(F.struct(*payload_columns))).alias("payload"),
        "source_file", F.lit(run_id).alias("run_id"))

    before = _snapshot_id(spark, tables.ORDER_LINES)
    apply.createOrReplaceTempView("finance_corrections_to_apply")
    month_condition = ""
    if month is not None:
        start, end = month_bounds(month)
        month_condition = (f" AND t.order_ts_corrected >= TIMESTAMP '{start:%Y-%m-%d %H:%M:%S}'"
                           f" AND t.order_ts_corrected < TIMESTAMP '{end:%Y-%m-%d %H:%M:%S}'")
    # Iceberg MERGE (SQL extension; iceberg.apache.org/docs/1.11.0/spark-writes/, "MERGE INTO").
    # Set, never add: re-running applies the same value again and changes nothing.
    spark.sql(f"""
        MERGE INTO {tables.ORDER_LINES} t
        USING finance_corrections_to_apply s
        ON t.order_id = s.order_id AND t.line_no = s.line_no{month_condition}
        WHEN MATCHED THEN UPDATE SET
            t.discount_ghs = s.correct_discount_ghs,
            t.corrected_on = s.raised_on""")
    after = _snapshot_id(spark, tables.ORDER_LINES)
    rejected.writeTo(tables.QUARANTINE).overwrite(overwrite_quarantine)

    # Reconciliation, read back: lines now carrying a correction, and quarantined rows.
    corrected = spark.table(tables.ORDER_LINES).filter(F.col("corrected_on").isNotNull())
    quarantine_scope = spark.table(tables.QUARANTINE).filter(overwrite_quarantine)
    if month is not None:
        start, end = month_bounds(month)
        corrected = corrected.filter((F.col("order_ts_corrected") >= F.lit(start))
                                     & (F.col("order_ts_corrected") < F.lit(end)))
    written_applied = corrected.count()
    change = corrected.agg(F.sum(F.col("discount_ghs") - F.col("discount_exported_ghs"))).first()[0]
    counts = {r.reason: r["count"] for r in quarantine_scope.groupBy("reason").count().collect()}
    written_quarantine = sum(counts.values())
    rows.unpersist()
    if written_applied != applied or applied + written_quarantine != in_scope:
        raise PipelineCheckError(
            f"reconciliation failed: {in_scope:,} correction rows in scope, {applied:,} to apply, "
            f"{written_applied:,} lines carry a correction, {written_quarantine:,} quarantined")

    return {
        "rows_in_scope": in_scope, "rows_curated": written_applied,
        "rows_quarantined": written_quarantine, "seconds": round(time.time() - started, 1),
        "detail": {
            "applied_to_lines": written_applied,
            "discount_change_ghs": str(change) if change is not None else "0",
            "quarantine_by_reason": dict(sorted(counts.items())),
            "snapshot_order_lines_before_merge": before,
            "snapshot_order_lines": after,
            "snapshot_quarantine": _snapshot_id(spark, tables.QUARANTINE),
        },
    }


def _snapshot_id(spark: SparkSession, table: str) -> int:
    return spark.sql(f"SELECT snapshot_id FROM {table}.snapshots "
                     "ORDER BY committed_at DESC LIMIT 1").first()[0]
