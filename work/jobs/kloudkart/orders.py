"""Order-lines stage: order exports -> lake.curated.order_lines, rejects -> lake.curated.quarantine.

Rules (data_findings.md):
  - both export schema versions read with their own contract; the v2 text customer id
    ("C0161490") keeps its digits as a number, which match the v1 and event ids (D20)
  - a line (order_id, line_no) found in several exports: the latest export wins (export
    date, then exported_at); earlier copies go to quarantine as superseded_by_later_export;
    a second copy inside the same export as duplicate_in_export (0 today, D65)
  - app clock: order_ts is kept; order_ts_corrected = order_ts - 1 hour for app orders
    stamped 59-62 minutes after their first purchase event (D49: every order is either
    0-2 or 59-62 minutes after it). The purchase-time span test (D51) shifted one order
    whose purchase was 30 Apr 2026 23:59:38 and gap 0.7 min; the misfiled_export guard
    caught it (evidence/pipeline/orders_clock_rule_check.txt). App orders without a
    purchase event (0 today, D69) are shifted when order_ts is from
    1 Mar 2025 01:00 up to 1 May 2026 00:00; those stamped 1 May 2026 00:00-00:59 are
    ambiguous: not shifted, flagged clock_fix_ambiguous and counted
  - status is the latest export's; pending lines are kept as sales (the % pending is
    shown downstream, data_findings.md "pending")
  - is_bulk_buyer from config.bulk_buyers; any other customer with a line of 20 or more
    units is counted as a warning (D53)
  - before_launch is a flag only (free-gift lines, D56)
  - discount_ghs is written as exported (also kept in discount_exported_ghs); the
    corrections stage then sets Finance's values with a MERGE
  - every row in scope ends up in exactly one of the two tables: checked, or the run fails

Month M is decided by order_ts_corrected. A month run reads every export file whose
recorded order_ts range (Parquet footer statistics) can hold a line of M after the clock
fix, i.e. overlaps [start of M, end of M + 1 hour). That includes the regular export of
M, the next month's export as a guard, and any re-export such as the 5 Jan 2026 copy of
November 2025, with no list of exports to maintain. A line kept from an export whose
main month (the month most of its lines belong to) is not the line's month is counted as
misfiled_export: kept, reported, the run does not fail.
"""
from __future__ import annotations

import datetime as dt
import time
from pathlib import Path

import pyarrow.parquet as pq
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from kloudkart import tables
from kloudkart.events import HISTORY_END, HISTORY_START, PipelineCheckError, month_bounds
from kloudkart.sources import (ORDER_CONTRACTS, PRODUCTS_CONTRACT, SchemaContractError,
                               classify_paths, read_contract)

CLOCK_GAP_SECONDS = (59 * 60, 62 * 60)   # order_ts - first purchase event, inclusive (D49)
CLOCK_ORDER_FROM = dt.datetime(2025, 3, 1, 1, tzinfo=dt.timezone.utc)   # no purchase event
CLOCK_ORDER_TO = dt.datetime(2026, 5, 1, tzinfo=dt.timezone.utc)        # exclusive
AMBIGUOUS_TO = dt.datetime(2026, 5, 1, 1, tzinfo=dt.timezone.utc)       # exclusive
BULK_QUANTITY = 20   # no customer but the bulk buyer has a line of 20 or more units (D53)

CURATED_COLUMNS = (
    "order_id", "line_no", "customer_id", "product_id", "category", "quantity",
    "unit_price_ghs", "discount_ghs", "discount_exported_ghs", "corrected_on", "correction_reason",
    "promo_code", "order_ts", "order_ts_corrected",
    "clock_fix_applied", "clock_fix_ambiguous", "channel", "city", "status", "is_bulk_buyer",
    "before_launch", "export_date", "exported_at", "schema_version", "source_file")


def _order_ts_range(path: Path) -> tuple[dt.datetime, dt.datetime] | None:
    """(min, max) recorded order_ts in one export file from its footer, or None if unknown."""
    meta = pq.ParquetFile(path).metadata
    column = meta.schema.names.index("order_ts")
    lows, highs = [], []
    for g in range(meta.num_row_groups):
        stats = meta.row_group(g).column(column).statistics
        if stats is None or not stats.has_min_max:
            return None
        lows.append(stats.min)
        highs.append(stats.max)
    return (min(lows), max(highs)) if lows else None


def select_files(orders_dir: Path, month: dt.date | None) -> list[Path]:
    """The export files to read: all, or those whose order_ts range can hold lines of <month>."""
    files = sorted(orders_dir.rglob("*.parquet"))
    if not files:
        raise SchemaContractError(f"no Parquet files under {orders_dir}")
    if month is None:
        return files
    start, end = month_bounds(month)
    low_limit = start.replace(tzinfo=None)
    high_limit = (end + dt.timedelta(hours=1)).replace(tzinfo=None)
    chosen = []
    for path in files:
        span = _order_ts_range(path)
        if span is None or (span[0] < high_limit and span[1] >= low_limit):
            chosen.append(path)
    return chosen


def _side_by_side(spark: SparkSession, orders_dir: Path, files: list[Path]) -> DataFrame:
    """Both schema versions with the same columns, before any rule is applied."""
    groups = classify_paths(files, ORDER_CONTRACTS, orders_dir)
    v1_contract, v2_contract = ORDER_CONTRACTS
    frames = []
    for contract, version in ((v1_contract, "v1"), (v2_contract, "v2")):
        if not groups[contract]:
            continue
        raw = read_contract(spark, orders_dir, contract, groups[contract])
        if version == "v1":
            customer = F.col("customer_id")
        else:
            customer = F.when(F.col("customer_id").rlike("^C[0-9]+$"),
                              F.substring("customer_id", 2, 100).cast("bigint"))
        frames.append(raw.select(
            "order_id", "line_no",
            customer.alias("customer_id"),
            F.col("customer_id").cast("string").alias("customer_id_raw"),
            "product_id", "quantity", "unit_price_ghs", "discount_ghs", "promo_code",
            F.col("order_ts").cast("timestamp").alias("order_ts"),
            "channel", "city", "status",
            F.col("exported_at").cast("timestamp").alias("exported_at"),
            "export_date", F.lit(version).alias("schema_version"), "source_file"))
    result = frames[0]
    for frame in frames[1:]:
        result = result.unionByName(frame)
    return result


def _first_purchase(spark: SparkSession, month: dt.date | None) -> DataFrame:
    """Earliest purchase event per order_id from curated events (a day either side of M)."""
    purchases = spark.table(tables.EVENTS).filter(
        (F.col("event_type") == "purchase") & F.col("order_id").isNotNull())
    if month is not None:
        start, end = month_bounds(month)
        purchases = purchases.filter(
            (F.col("event_ts") >= F.lit(start - dt.timedelta(days=1)))
            & (F.col("event_ts") < F.lit(end + dt.timedelta(days=1))))
    return purchases.groupBy("order_id").agg(F.min("event_ts").alias("purchase_ts"))


def _with_clock(rows: DataFrame, purchases: DataFrame) -> DataFrame:
    """Add order_ts_corrected, clock_fix_applied and clock_fix_ambiguous (gap rule, D49)."""
    rows = rows.join(purchases, "order_id", "left")
    app = F.col("channel") == "app"
    ts, purchase = F.col("order_ts"), F.col("purchase_ts")
    gap = F.unix_timestamp(ts) - F.unix_timestamp(purchase)
    by_event = gap.between(*CLOCK_GAP_SECONDS)
    by_order = purchase.isNull() & (ts >= F.lit(CLOCK_ORDER_FROM)) & (ts < F.lit(CLOCK_ORDER_TO))
    ambiguous = app & purchase.isNull() & (ts >= F.lit(CLOCK_ORDER_TO)) & (ts < F.lit(AMBIGUOUS_TO))
    applied = F.coalesce(app & (by_event | by_order), F.lit(False))
    return (rows.withColumn("clock_fix_applied", applied)
                .withColumn("clock_fix_ambiguous", F.coalesce(ambiguous, F.lit(False)))
                .withColumn("order_ts_corrected", F.when(applied, ts - F.expr("INTERVAL 1 HOUR")).otherwise(ts))
                .drop("purchase_ts"))


def _export_main_month(rows: DataFrame) -> DataFrame:
    """Per export date, the month (of order_ts_corrected) most of its lines belong to."""
    per_month = rows.groupBy("export_date", F.trunc("order_ts_corrected", "month").alias("m")) \
                    .count()
    best = Window.partitionBy("export_date").orderBy(F.col("count").desc(), F.col("m"))
    return (per_month.withColumn("rank", F.row_number().over(best))
                     .filter(F.col("rank") == 1)
                     .select("export_date", F.col("m").alias("export_main_month")))


def _classify(rows: DataFrame, products: DataFrame, bulk: DataFrame) -> DataFrame:
    """Add the curated columns and `reason` (NULL = curated, else why it is quarantined)."""
    line = ["order_id", "line_no"]
    latest = Window.partitionBy(*line).orderBy(
        F.col("export_date").desc(), F.col("exported_at").desc(), F.col("source_file").desc())
    rows = (rows.withColumn("copy_no", F.row_number().over(latest))
                .withColumn("latest_export", F.first("export_date").over(latest)))
    rows = (rows.join(F.broadcast(products), "product_id", "left")
                .join(F.broadcast(bulk.select("customer_id", F.lit(True).alias("bulk"))),
                      "customer_id", "left"))
    ts = F.col("order_ts_corrected")
    reason = (F.when(F.col("order_id").isNull() | F.col("line_no").isNull()
                     | F.col("order_ts").isNull() | F.col("channel").isNull(),
                     "missing_required_field")
              .when((ts < F.lit(HISTORY_START)) | (ts >= F.lit(HISTORY_END)), "outside_history_window")
              .when((F.col("copy_no") > 1) & (F.col("export_date") == F.col("latest_export")),
                    "duplicate_in_export")
              .when(F.col("copy_no") > 1, "superseded_by_later_export")
              .when(F.col("product_id").isNull() | F.col("category").isNull(), "unknown_product")
              .when(F.col("customer_id").isNull(), "invalid_customer_id"))
    return (rows.withColumn("reason", reason)
                .withColumn("discount_exported_ghs", F.col("discount_ghs"))
                .withColumn("corrected_on", F.lit(None).cast("date"))
                .withColumn("correction_reason", F.lit(None).cast("string"))
                .withColumn("detail", F.when(F.col("reason") == "superseded_by_later_export",
                                             F.concat(F.lit("kept export "),
                                                      F.col("latest_export").cast("string"))))
                .withColumn("is_bulk_buyer", F.coalesce(F.col("bulk"), F.lit(False)))
                .withColumn("before_launch", F.to_date(ts) < F.col("launched_on"))
                .withColumn("period_ts", F.coalesce(ts, F.col("export_date").cast("timestamp"))))


def run(spark: SparkSession, root: Path, month: dt.date | None, run_id: str) -> dict:
    """Build curated order lines for the whole history (month None) or one month."""
    started = time.time()
    orders_dir = root / "orders"
    files = select_files(orders_dir, month)
    raw = _side_by_side(spark, orders_dir, files)
    products = read_contract(spark, root / "reference", PRODUCTS_CONTRACT,
                             [str(root / "reference" / "products.parquet")]) \
        .select("product_id", "category", "launched_on")
    bulk = spark.table(tables.BULK_BUYERS)

    # Cached: the export main months and the lines in scope both come from it (5.3 M rows).
    clocked = _with_clock(raw, _first_purchase(spark, month)).cache()
    main_month = _export_main_month(clocked)
    rows = clocked
    if month is None:
        overwrite_lines: Column = F.lit(True)
        overwrite_quarantine: Column = F.col("source_table") == "order_lines"
    else:
        start, end = month_bounds(month)
        period = F.coalesce(F.col("order_ts_corrected"), F.col("export_date").cast("timestamp"))
        rows = rows.filter((period >= F.lit(start)) & (period < F.lit(end)))
        overwrite_lines = ((F.col("order_ts_corrected") >= F.lit(start))
                           & (F.col("order_ts_corrected") < F.lit(end)))
        overwrite_quarantine = ((F.col("source_table") == "order_lines")
                                & (F.col("period_ts") >= F.lit(start))
                                & (F.col("period_ts") < F.lit(end)))

    in_scope = rows.count()
    classified = _classify(rows, products, bulk)
    curated = classified.filter(F.col("reason").isNull()).select(
        *CURATED_COLUMNS, F.lit(run_id).alias("run_id"))
    payload = [c for c in raw.columns]
    rejected = classified.filter(F.col("reason").isNotNull()).select(
        F.lit("order_lines").alias("source_table"), "reason", "detail",
        F.concat_ws(":", "order_id", F.col("line_no").cast("string"), F.col("export_date").cast("string"))
         .alias("record_key"),
        "period_ts", F.to_json(F.struct(*payload)).alias("payload"), "source_file",
        F.lit(run_id).alias("run_id"))

    curated.writeTo(tables.ORDER_LINES).overwrite(overwrite_lines)
    rejected.writeTo(tables.QUARANTINE).overwrite(overwrite_quarantine)

    # Reconciliation and warnings, read back from what was written.
    lines_scope = spark.table(tables.ORDER_LINES)
    quarantine_scope = spark.table(tables.QUARANTINE).filter(F.col("source_table") == "order_lines")
    if month is not None:
        lines_scope = lines_scope.filter(overwrite_lines)
        quarantine_scope = quarantine_scope.filter(overwrite_quarantine)
    written = lines_scope.agg(
        F.count(F.lit(1)).alias("lines"),
        F.sum(F.col("clock_fix_applied").cast("long")).alias("clock_fixed"),
        F.sum(F.col("clock_fix_ambiguous").cast("long")).alias("ambiguous"),
        F.sum(((F.col("quantity") >= BULK_QUANTITY) & ~F.col("is_bulk_buyer")).cast("long"))
         .alias("large_lines_other_customers"),
        F.sum(F.col("before_launch").cast("long")).alias("before_launch")).first()
    misfiled = (lines_scope.join(main_month, "export_date")
                .filter(F.trunc("order_ts_corrected", "month") != F.col("export_main_month"))
                .count())
    counts = {(r.reason, r.detail): r["count"] for r in
              quarantine_scope.groupBy("reason", "detail").count().collect()}
    written_quarantine = sum(counts.values())
    clocked.unpersist()
    if written["lines"] + written_quarantine != in_scope:
        raise PipelineCheckError(
            f"reconciliation failed: {in_scope:,} lines in scope, {written['lines']:,} curated + "
            f"{written_quarantine:,} quarantined = {written['lines'] + written_quarantine:,}")

    return {
        "rows_in_scope": in_scope, "rows_curated": written["lines"],
        "rows_quarantined": written_quarantine, "seconds": round(time.time() - started, 1),
        "detail": {
            "files_read": len(files),
            "exports_read": sorted({p.parent.name.removeprefix("export_date=") for p in files}),
            "quarantine_by_reason": {f"{r}/{d}" if d else r: n
                                     for (r, d), n in sorted(counts.items(), key=str) if r},
            "clock_fix_applied": written["clock_fixed"] or 0,
            "before_launch_lines": written["before_launch"] or 0,
            "warnings": {"clock_fix_ambiguous": written["ambiguous"] or 0,
                         "misfiled_export": misfiled,
                         "lines_of_20_plus_units_not_bulk_buyer":
                             written["large_lines_other_customers"] or 0},
            "snapshot_order_lines": _snapshot_id(spark, tables.ORDER_LINES),
            "snapshot_quarantine": _snapshot_id(spark, tables.QUARANTINE),
        },
    }


def _snapshot_id(spark: SparkSession, table: str) -> int:
    return spark.sql(f"SELECT snapshot_id FROM {table}.snapshots "
                     "ORDER BY committed_at DESC LIMIT 1").first()[0]
