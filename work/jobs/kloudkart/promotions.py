"""Promotion stage: lake.curated.promotion_windows and lake.curated.promotion_performance.

Comparison windows (Kemoko's definition, data_findings.md and the layout ADR):
  - the same weekday and clock hours in each of the 4 weeks before the promotion
  - a week is dropped if its window overlaps any promotion, touches a day in
    config.data_gaps, or starts before 1 Oct 2024
  - a category promotion compares that category only; Black Friday (category ALL) all
  - the baseline is the MEDIAN of the remaining windows; fewer than 2 = "no baseline";
    exactly 2 gets an explicit warning in the note (the median of 2 is their mean)
  - the same windows serve revenue, orders, views, cart adds and purchases

Measures: net revenue = quantity x unit price - discount (Finance-corrected), cancelled
lines left out (the analyst's method; whether returns count is a question for Nana).
Time = order_ts_corrected for orders, event_ts for events. The headline ratio leaves the
bulk buyer out; the ratio with them is shown beside it, with their share of the window.
Provisional = the window, or its comparison windows pooled, is more than 50% pending by
net revenue (D70, D72). Promotion times are Ghana local time, which is UTC+0 all year.

Both tables are rewritten whole on every run (74 and 370 rows). A full run measures every
window. A month run re-measures only the windows that overlap month M, reading facts for
just that time span (Iceberg prunes the other months), and keeps every other window's
stored measures: no other month's facts changed. A promotion's comparison weeks reach back
into the previous month, so one month's change can move promotions in two months, and
the performance table is always recomputed from all windows. If the window definitions
differ from the stored ones (calendar or data gaps changed), every window is measured.
Facts are matched to windows by clock hour (see _match).
"""
from __future__ import annotations

import datetime as dt
import time
from pathlib import Path
from types import SimpleNamespace

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from kloudkart import tables
from kloudkart.events import HISTORY_START, PipelineCheckError, month_bounds
from kloudkart.sources import PROMOTIONS_SCHEMA, read_csv_permissive

COMPARISON_WEEKS = 4     # same hours 1-4 weeks before: a month of normal trading (data_findings.md)
MIN_WINDOWS = 2          # fewer = "no baseline": one week is an anecdote, not a median
WEAK_WINDOWS = 2         # this many = baseline_status "weak", with a warning in the note
PENDING_LIMIT_PCT = 50.0  # provisional above this: about 2.5 % expected overstatement at D65's
                          # cancellation rate; catches exactly the 12 late-month promotions (D70, D72)
UTC = dt.timezone.utc

_WINDOW_SCHEMA = T.StructType([
    T.StructField("promo_code", T.StringType()), T.StructField("window_kind", T.StringType()),
    T.StructField("weeks_before", T.IntegerType()),
    T.StructField("window_start", T.TimestampType()), T.StructField("window_end", T.TimestampType()),
    T.StructField("category", T.StringType()), T.StructField("dropped_reason", T.StringType()),
])
_WINDOW_KEY = ["promo_code", "window_kind", "weeks_before"]
_DEFINITION = [f.name for f in _WINDOW_SCHEMA.fields]


def _windows(promos: list, gaps: list[dt.date]) -> list[tuple]:
    """Each promotion's own window and its 4 comparison windows, with why a week is dropped."""
    spans = [(p.start, p.end) for p in promos]
    rows = []
    for p in promos:
        category = None if p.category == "ALL" else p.category
        rows.append((p.promo_code, "promotion", 0, p.start, p.end, category, None))
        for k in range(1, COMPARISON_WEEKS + 1):
            s, e = p.start - dt.timedelta(weeks=k), p.end - dt.timedelta(weeks=k)
            if s < HISTORY_START:
                reason = "before_history"
            elif any(s < qe and e > qs for qs, qe in spans):
                reason = "overlaps_promotion"
            elif any(s < dt.datetime.combine(g + dt.timedelta(days=1), dt.time(), UTC)
                     and e > dt.datetime.combine(g, dt.time(), UTC) for g in gaps):
                reason = "data_gap"
            else:
                reason = None
            rows.append((p.promo_code, "comparison", k, s, e, category, reason))
    return rows


def _match(facts: DataFrame, windows: DataFrame, time_column: str) -> DataFrame:
    """Facts inside each window (and its category).

    Each window is split into its clock hours and joined on the fact's hour: an equi-join
    against a small broadcast table (a few thousand window-hours), so every fact row costs
    one hash lookup. The exact [start, end) test is applied after the join. A first attempt
    ORed the ~350 window ranges into one filter: Iceberg could not prune with it, and Spark
    tested every one of 108 M events against all of them (stopped after 10 minutes).
    """
    hours = windows.select(
        "promo_code", "window_kind", "weeks_before", "window_start", "window_end",
        F.col("category").alias("window_category"),
        F.explode(F.sequence(F.date_trunc("hour", "window_start"),
                             F.col("window_end") - F.expr("INTERVAL 1 SECOND"),
                             F.expr("INTERVAL 1 HOUR"))).alias("window_hour"))
    return (facts.withColumn("window_hour", F.date_trunc("hour", F.col(time_column)))
                 .join(F.broadcast(hours), "window_hour")
                 .filter((F.col(time_column) >= F.col("window_start"))
                         & (F.col(time_column) < F.col("window_end"))
                         & (F.col("window_category").isNull()
                            | (F.col("category") == F.col("window_category")))))


def run(spark: SparkSession, root: Path, month: dt.date | None, run_id: str) -> dict:
    """Rewrite both promotion tables; a month run re-measures only the windows that overlap it."""
    started = time.time()
    raw = read_csv_permissive(spark, root / "reference" / "promotions.csv", PROMOTIONS_SCHEMA)
    unusable = (F.col("_corrupt").isNotNull()
                | F.col("starts_at_local").isNull() | F.col("ends_at_local").isNull()
                | (F.col("ends_at_local") <= F.col("starts_at_local")))
    bad = raw.filter(unusable)
    good = raw.filter(~unusable)
    promos = [r for r in good.select(
        "promo_code", "promo_name", "category", "discount_pct",
        F.col("starts_at_local").cast("timestamp").alias("start"),
        F.col("ends_at_local").cast("timestamp").alias("end")).collect()]
    promos = [r.asDict() for r in promos]
    for p in promos:   # collected timestamps are naive UTC (session zone UTC)
        p["start"], p["end"] = p["start"].replace(tzinfo=UTC), p["end"].replace(tzinfo=UTC)
    promos_rows = [SimpleNamespace(**p) for p in promos]
    gaps = [r.gap_date for r in spark.table(tables.DATA_GAPS).collect()]

    windows = spark.createDataFrame(_windows(promos_rows, gaps), _WINDOW_SCHEMA)

    # Which windows to measure now. The stored rows are copied out (370 rows) so the new
    # table is not written from a plan that still reads it.
    stored_table = spark.table(tables.PROMOTION_WINDOWS)
    stored = spark.createDataFrame(stored_table.collect(), stored_table.schema)
    same_definition = (windows.exceptAll(stored.select(*_DEFINITION)).count() == 0
                       and stored.select(*_DEFINITION).exceptAll(windows).count() == 0)
    if month is None or not same_definition:
        mode = "all windows" if month is None else "all windows (definitions changed)"
        to_measure, kept = windows, None
        span_column = None
    else:
        start, end = month_bounds(month)
        overlaps = (F.col("window_end") > F.lit(start)) & (F.col("window_start") < F.lit(end))
        to_measure = windows.filter(overlaps)
        kept = stored.filter(~overlaps)
        bounds = to_measure.agg(F.min("window_start"), F.max("window_end")).first()
        lo, hi = (bounds[0], bounds[1]) if bounds[0] is not None else (start, start)
        mode = "windows overlapping the month"
        span_column = (F.lit(lo).cast("timestamp"), F.lit(hi).cast("timestamp"))
    used = to_measure.filter(F.col("dropped_reason").isNull()).cache()
    n_measured = used.count()

    def in_time(column: str) -> Column:
        """The facts the windows being measured can see; a range filter Iceberg prunes on."""
        if span_column is None:
            return F.lit(True)
        return (F.col(column) >= span_column[0]) & (F.col(column) < span_column[1])

    lines = (spark.table(tables.ORDER_LINES)
             .filter(in_time("order_ts_corrected") & (F.col("status") != "cancelled"))
             .select("order_id", "category", "status", "is_bulk_buyer", "order_ts_corrected",
                     (F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")).alias("net")))
    events = (spark.table(tables.EVENTS)
              .filter(in_time("event_ts") & F.col("event_type").isin("view", "add_to_cart", "purchase"))
              .select("event_type", "category", "event_ts"))

    bulk = F.col("is_bulk_buyer")
    order_measures = _match(lines, used, "order_ts_corrected").groupBy(
        "promo_code", "window_kind", "weeks_before").agg(
        F.countDistinct("order_id").alias("orders"),
        F.countDistinct(F.when(~bulk, F.col("order_id"))).alias("orders_excl_bulk"),
        F.sum("net").cast("decimal(18,2)").alias("net_revenue_ghs"),
        F.sum(F.when(~bulk, F.col("net"))).cast("decimal(18,2)").alias("net_revenue_excl_bulk_ghs"),
        F.sum(F.when(bulk, F.col("net"))).cast("decimal(18,2)").alias("bulk_net_revenue_ghs"),
        F.sum(F.when(F.col("status") == "pending", F.col("net"))).cast("decimal(18,2)")
         .alias("pending_net_revenue_ghs"))
    event_measures = _match(events, used, "event_ts").groupBy(
        "promo_code", "window_kind", "weeks_before").agg(
        F.count_if(F.col("event_type") == "view").alias("views"),
        F.count_if(F.col("event_type") == "add_to_cart").alias("cart_adds"),
        F.count_if(F.col("event_type") == "purchase").alias("purchases"))

    # A used window with no sales or events gets 0; a dropped window gets NULL (not measured).
    key = _WINDOW_KEY
    window_rows = (to_measure.join(order_measures, key, "left").join(event_measures, key, "left")
                   .withColumn("run_id", F.lit(run_id)))
    measured = F.col("dropped_reason").isNull()
    for c in ("orders", "orders_excl_bulk", "views", "cart_adds", "purchases"):
        window_rows = window_rows.withColumn(c, F.when(measured, F.coalesce(F.col(c), F.lit(0))))
    for c in ("net_revenue_ghs", "net_revenue_excl_bulk_ghs", "bulk_net_revenue_ghs",
              "pending_net_revenue_ghs"):
        window_rows = window_rows.withColumn(
            c, F.when(measured, F.coalesce(F.col(c), F.lit(0).cast("decimal(18,2)"))))
    if kept is not None:   # unchanged windows keep their measures and the run_id that measured them
        window_rows = window_rows.unionByName(kept.select(*window_rows.columns))
    window_rows.writeTo(tables.PROMOTION_WINDOWS).overwrite(F.lit(True))

    performance = _performance(spark.table(tables.PROMOTION_WINDOWS), good, run_id)
    performance.writeTo(tables.PROMOTION_PERFORMANCE).overwrite(F.lit(True))
    used.unpersist()

    written = spark.table(tables.PROMOTION_PERFORMANCE)
    n_written = written.count()
    summary = written.agg(
        F.count_if(F.col("baseline_status") == "no baseline").alias("no_baseline"),
        F.count_if(F.col("baseline_status") == "weak").alias("weak"),
        F.count_if(F.col("provisional")).alias("provisional")).first()
    n_bad = bad.count()
    n_raw = raw.count()
    if n_written + n_bad != n_raw:
        raise PipelineCheckError(f"reconciliation failed: {n_raw} promotions, {n_written} written, "
                                 f"{n_bad} unusable")
    if n_bad:
        raise PipelineCheckError(f"{n_bad} promotion calendar rows cannot be used (parse failure or "
                                 "end not after start); fix the calendar before reporting")
    windows_written = spark.table(tables.PROMOTION_WINDOWS)
    return {
        "rows_in_scope": n_raw, "rows_curated": n_written, "rows_quarantined": 0,
        "seconds": round(time.time() - started, 1),
        "detail": {
            "measured": f"{n_measured} used windows re-measured ({mode})",
            "windows": windows_written.count(),
            "comparison_windows_used": windows_written.filter(
                (F.col("window_kind") == "comparison") & F.col("dropped_reason").isNull()).count(),
            "dropped": {r.dropped_reason: r["count"] for r in windows_written.filter(
                F.col("dropped_reason").isNotNull()).groupBy("dropped_reason").count().collect()},
            "baseline": {"no_baseline": summary.no_baseline, "weak_2_windows": summary.weak},
            "provisional": summary.provisional,
            "snapshot_promotion_performance": tables.current_snapshot_id(spark, tables.PROMOTION_PERFORMANCE),
        },
    }


def _performance(windows: DataFrame, promos: DataFrame, run_id: str) -> DataFrame:
    """One row per promotion: its window, the median comparison window, ratios and flags."""
    own = windows.filter(F.col("window_kind") == "promotion").select(
        "promo_code", "net_revenue_ghs", "net_revenue_excl_bulk_ghs", "bulk_net_revenue_ghs",
        "pending_net_revenue_ghs", "orders", "orders_excl_bulk", "views", "cart_adds", "purchases")
    comp = windows.filter((F.col("window_kind") == "comparison") & F.col("dropped_reason").isNull())
    median = lambda c: F.percentile(F.col(c).cast("double"), 0.5)   # exact median
    base = comp.groupBy("promo_code").agg(
        F.count(F.lit(1)).alias("comparison_windows"),
        median("net_revenue_excl_bulk_ghs").alias("b_net_excl"),
        median("net_revenue_ghs").alias("b_net"),
        median("orders_excl_bulk").alias("b_orders"),
        median("views").alias("b_views"), median("cart_adds").alias("b_cart"),
        median("purchases").alias("b_purchases"),
        (F.sum("pending_net_revenue_ghs") / F.nullif(F.sum("net_revenue_ghs"), F.lit(0)) * 100)
         .cast("double").alias("baseline_pct_pending_revenue"))
    dropped = windows.filter((F.col("window_kind") == "comparison") & F.col("dropped_reason").isNotNull()) \
        .groupBy("promo_code").agg(F.concat_ws(", ", F.sort_array(F.collect_list(
            F.concat(F.col("weeks_before").cast("string"), F.lit(":"), F.col("dropped_reason")))))
            .alias("comparison_weeks_dropped"))

    n = F.coalesce(F.col("comparison_windows"), F.lit(0))
    has_base = n >= MIN_WINDOWS
    ratio = lambda num, den: F.when(has_base, F.col(num).cast("double") / F.nullif(F.col(den), F.lit(0.0)))
    own_pending = (F.col("pending_net_revenue_ghs") / F.nullif(F.col("net_revenue_ghs"), F.lit(0)) * 100) \
        .cast("double")
    status = (F.when(n < MIN_WINDOWS, "no baseline").when(n == WEAK_WINDOWS, "weak").otherwise("ok"))
    provisional = (F.coalesce(own_pending > PENDING_LIMIT_PCT, F.lit(False))
                   | F.coalesce(F.col("baseline_pct_pending_revenue") > PENDING_LIMIT_PCT, F.lit(False)))
    note = F.concat_ws(" ",
        F.when(n < MIN_WINDOWS, F.concat(
            F.lit("No baseline: "), n.cast("string"),
            F.lit(f" of the {COMPARISON_WEEKS} comparison weeks could be used (the others fall "
                  "before 1 Oct 2024, overlap another promotion or a data gap), so no ratio is "
                  "given."))),
        F.when(n == WEAK_WINDOWS, F.lit(
            f"Weak baseline: only {WEAK_WINDOWS} comparison weeks were usable, so the baseline is "
            "their average and one unusual week moves it a lot. Treat this ratio as less certain "
            f"than one built on {WEAK_WINDOWS + 1} or {COMPARISON_WEEKS} weeks.")),
        F.when(provisional, F.lit(
            "Provisional: more than half of the revenue in this window or its comparison weeks "
            "was still pending when exported; some of it may later be cancelled.")))
    promo_cols = promos.select(
        "promo_code", "promo_name",
        F.when(F.col("category") != "ALL", F.col("category")).alias("category"), "discount_pct",
        F.col("starts_at_local").cast("timestamp").alias("starts_at"),
        F.col("ends_at_local").cast("timestamp").alias("ends_at"))
    return (promo_cols.join(own, "promo_code", "left").join(base, "promo_code", "left")
            .join(dropped, "promo_code", "left")
            .select(
                "promo_code", "promo_name", "category", "discount_pct", "starts_at", "ends_at",
                ratio("net_revenue_excl_bulk_ghs", "b_net_excl").alias("revenue_ratio"),
                ratio("net_revenue_ghs", "b_net").alias("revenue_ratio_incl_bulk"),
                ratio("orders_excl_bulk", "b_orders").alias("orders_ratio"),
                ratio("views", "b_views").alias("views_ratio"),
                ratio("cart_adds", "b_cart").alias("cart_adds_ratio"),
                ratio("purchases", "b_purchases").alias("purchases_ratio"),
                n.cast("int").alias("comparison_windows"),
                status.alias("baseline_status"), provisional.alias("provisional"),
                F.when(note != "", note).alias("note"),
                "net_revenue_ghs", "net_revenue_excl_bulk_ghs",
                F.col("b_net_excl").cast("decimal(18,2)").alias("baseline_net_revenue_excl_bulk_ghs"),
                F.col("b_net").cast("decimal(18,2)").alias("baseline_net_revenue_ghs"),
                (F.col("bulk_net_revenue_ghs") / F.nullif(F.col("net_revenue_ghs"), F.lit(0)) * 100)
                 .cast("double").alias("bulk_buyer_share_pct"),
                F.col("orders").cast("bigint").alias("orders"), "orders_excl_bulk",
                "views", "cart_adds", "purchases",
                own_pending.alias("pct_pending_revenue"), "baseline_pct_pending_revenue",
                "comparison_weeks_dropped", F.lit(run_id).alias("run_id")))


