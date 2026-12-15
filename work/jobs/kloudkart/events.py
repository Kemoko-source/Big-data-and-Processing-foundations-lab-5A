"""Events stage: clickstream exports -> lake.curated.events, rejects -> lake.curated.quarantine.

Rules (data_findings.md):
  - both platforms read with their own schema contract, then put side by side:
    old-platform times are UTC already (D13); new-platform prices are pesewas (D21)
  - old event type names mapped to the new ones through config.event_type_map; the run
    fails if any exported type is not in the map
  - customer_id 0 (new platform) is anonymous, as NULL is on the old platform (D37)
  - repeated event_id within a platform: the earliest-arriving copy is kept, later copies
    go to quarantine as duplicate_event (duplicate_event_conflict if any column differs)
  - events before 1 Oct 2024 or from 1 Oct 2026 go to quarantine as outside_history_window
  - category and launch date come from the products table; before_launch is a flag only
  - every row in scope ends up in exactly one of the two tables: checked, or the run fails

Scope. Full: every file. Month M: the files that can hold events of M (old platform: the
folders for M and M+1, because folders are arrival months; new platform: ingest dates from
the 1st of M to 7 days after its end), then only rows whose period falls in M. The month's
rows in both tables are replaced with an overwrite filtered on that month, which lines up
with the monthly partitions, so no other month is touched.
"""
from __future__ import annotations

import datetime as dt
import re
import time
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from kloudkart import tables
from kloudkart.sources import (CLICKSTREAM_CONTRACTS, PRODUCTS_CONTRACT, SchemaContractError,
                               classify_paths, read_contract)

HISTORY_START = dt.datetime(2024, 10, 1, tzinfo=dt.timezone.utc)
HISTORY_END = dt.datetime(2026, 10, 1, tzinfo=dt.timezone.utc)   # exclusive
MAX_LAG_DAYS = 7   # longest arrival lag seen (D12); later arrivals are counted as a warning


class PipelineCheckError(RuntimeError):
    """A pipeline check failed: stop the run rather than write wrong numbers."""


def month_bounds(month: dt.date) -> tuple[dt.datetime, dt.datetime]:
    """[start, end) of a calendar month, in UTC."""
    start = dt.datetime(month.year, month.month, 1, tzinfo=dt.timezone.utc)
    end = dt.datetime(month.year + month.month // 12, month.month % 12 + 1, 1, tzinfo=dt.timezone.utc)
    return start, end


def select_files(clickstream_dir: Path, month: dt.date | None) -> list[Path]:
    """The clickstream files to read: all of them, or those that can hold events of <month>."""
    files = sorted(clickstream_dir.rglob("*.parquet"))
    if month is None:
        return files
    start, end = month_bounds(month)
    next_month = end.date()
    last_ingest = end.date() - dt.timedelta(days=1) + dt.timedelta(days=MAX_LAG_DAYS)
    chosen = []
    for path in files:
        relative = path.relative_to(clickstream_dir).as_posix()
        old = re.match(r"year=(\d{4})/month=(\d{2})/", relative)
        new = re.match(r"ingest_date=(\d{4}-\d{2}-\d{2})/", relative)
        if old:
            if dt.date(int(old[1]), int(old[2]), 1) in (start.date(), next_month):
                chosen.append(path)
        elif new:
            if start.date() <= dt.date.fromisoformat(new[1]) <= last_ingest:
                chosen.append(path)
        else:
            raise SchemaContractError(f"clickstream file in an unknown folder layout: {relative}")
    return chosen


def _side_by_side(spark: SparkSession, clickstream_dir: Path, files: list[Path]) -> DataFrame:
    """Both platforms' rows with the same columns, before any rule is applied."""
    groups = classify_paths(files, CLICKSTREAM_CONTRACTS, clickstream_dir)
    old_contract, new_contract = CLICKSTREAM_CONTRACTS
    frames = []
    if groups[old_contract]:
        old = read_contract(spark, clickstream_dir, old_contract, groups[old_contract])
        frames.append(old.select(
            F.lit("v1").alias("platform"), "event_id", "session_id", "customer_id", "product_id",
            F.col("event_type").alias("event_type_raw"),
            F.col("event_ts").cast("timestamp").alias("event_ts"),
            F.col("price_ghs").cast("decimal(12,2)").alias("price_ghs"),
            "device", "city", "referrer", "order_id",
            F.lit(None).cast("string").alias("app_version"),
            F.make_date("year", "month", F.lit(1)).alias("arrival_date"), "source_file"))
    if groups[new_contract]:
        new = read_contract(spark, clickstream_dir, new_contract, groups[new_contract])
        frames.append(new.select(
            F.lit("v2").alias("platform"), "event_id", "session_id",
            F.when(F.col("customer_id") == 0, F.lit(None)).otherwise(F.col("customer_id"))
             .alias("customer_id"),
            "product_id", F.col("event_type").alias("event_type_raw"), "event_ts",
            (F.col("price_pesewas").cast("decimal(14,0)") / 100).cast("decimal(12,2)").alias("price_ghs"),
            "device", "city", "referrer", "order_id", "app_version",
            F.col("ingest_date").alias("arrival_date"), "source_file"))
    result = frames[0]
    for frame in frames[1:]:
        result = result.unionByName(frame)
    return result


def _check_event_types(spark: SparkSession, rows: DataFrame, type_map: DataFrame) -> None:
    """Fail if the map does not give both platforms the same set of types, or misses a type."""
    targets = {platform: set(r.event_type for r in type_map.filter(F.col("platform") == platform)
                             .select("event_type").collect())
               for platform in ("v1", "v2")}
    if targets["v1"] != targets["v2"]:
        raise PipelineCheckError(f"{tables.EVENT_TYPE_MAP} maps the platforms to different "
                                 f"type sets: v1 {sorted(targets['v1'])}, v2 {sorted(targets['v2'])}")
    unmapped = (rows.select("platform", "event_type_raw").distinct()
                .join(type_map, ["platform", "event_type_raw"], "left_anti").collect())
    if unmapped:
        found = sorted((r.platform, r.event_type_raw) for r in unmapped)
        raise PipelineCheckError(f"event types not in {tables.EVENT_TYPE_MAP}: {found}. "
                                 "Add them to the map (with the curated name) and re-run.")


def _id_key() -> Column:
    return F.xxhash64("platform", "event_id")


def _repeated_keys(rows: DataFrame) -> DataFrame:
    """The id keys (see _classify) that occur more than once among <rows>."""
    return (rows.groupBy(_id_key().alias("id_key")).count()
                .filter(F.col("count") > 1).select("id_key"))


def _arrived_late() -> Column:
    """v2: arrived more than MAX_LAG_DAYS after the event day; v1: folder later than M+1."""
    event_ts = F.col("event_ts")
    late = F.when(F.col("platform") == "v2",
                  F.datediff("arrival_date", F.to_date(event_ts)) > MAX_LAG_DAYS) \
            .otherwise(F.col("arrival_date") > F.add_months(F.trunc(event_ts, "month"), 1))
    return F.coalesce(late, F.lit(False))


def _classify(rows: DataFrame, products: DataFrame, type_map: DataFrame,
              repeated: DataFrame | None = None) -> DataFrame:
    """Add the curated columns and `reason` (NULL = curated, else why it is quarantined).

    <repeated> is _repeated_keys(rows), passed in when the caller has it cached already.
    """
    content = [c for c in rows.columns if c not in ("arrival_date", "source_file")]

    # Repeated event ids are rare (D04: 429,495 of 108 M), so the ranking window runs only
    # over the rows whose id repeats; the others need no window at all.
    # The search runs on a 64-bit hash of (platform, event_id), not the text id: the
    # aggregate over every row shuffles and holds 8 bytes per id instead of the string
    # (full rebuild: 420 s and up to 6.9 GB spilled with text ids). Two different ids that
    # share a hash only become candidates; the window below ranks candidates by the real
    # (platform, event_id), so such a pair still gets copy_no 1 each and is kept.
    rows = rows.withColumn("id_key", _id_key())
    if repeated is None:
        repeated = _repeated_keys(rows)
    single = rows.join(F.broadcast(repeated), "id_key", "left_anti") \
                 .withColumn("copy_no", F.lit(1)).withColumn("differs", F.lit(False))
    by_arrival = Window.partitionBy("platform", "event_id").orderBy("arrival_date", "source_file")
    # The content hash (to tell an exact re-send from a changed copy) is only needed for
    # these rows, so it is not computed for the other 107 M.
    multiple = (rows.join(F.broadcast(repeated), "id_key", "left_semi")
                .withColumn("content_hash", F.xxhash64(*content))
                .withColumn("copy_no", F.row_number().over(by_arrival))
                .withColumn("differs", F.col("content_hash") != F.first("content_hash").over(by_arrival))
                .drop("content_hash"))
    rows = single.unionByName(multiple).drop("id_key")
    return _reasons(rows, products, type_map)


def _reasons(rows: DataFrame, products: DataFrame, type_map: DataFrame) -> DataFrame:
    """Join the type map and products, then set `reason` and the flags from copy_no/differs."""
    rows = (rows.join(F.broadcast(type_map), ["platform", "event_type_raw"], "left")
                .join(F.broadcast(products), "product_id", "left"))
    event_ts = F.col("event_ts")
    reason = (F.when(F.col("event_id").isNull() | event_ts.isNull() | F.col("event_type_raw").isNull(),
                     "missing_required_field")
              .when((event_ts < F.lit(HISTORY_START)) | (event_ts >= F.lit(HISTORY_END)),
                    "outside_history_window")
              .when((F.col("copy_no") > 1) & F.col("differs"), "duplicate_event_conflict")
              .when(F.col("copy_no") > 1, "duplicate_event")
              .when(F.col("product_id").isNull() & (F.col("event_type") != "search"), "missing_product")
              .when(F.col("product_id").isNotNull() & F.col("category").isNull(), "unknown_product"))
    detail = (F.when(event_ts < F.lit(HISTORY_START), "before_start")
              .when(event_ts >= F.lit(HISTORY_END), "after_end"))
    return (rows.withColumn("reason", reason)
                .withColumn("detail", F.when(F.col("reason") == "outside_history_window", detail))
                .withColumn("before_launch", F.to_date(event_ts) < F.col("launched_on"))
                .withColumn("arrived_late", _arrived_late())
                .withColumn("period_ts", F.coalesce(event_ts, F.col("arrival_date").cast("timestamp"))))


def _snapshot_id(spark: SparkSession, table: str) -> int:
    """The table's current snapshot id, for the run log and for time travel."""
    return spark.sql(f"SELECT snapshot_id FROM {table}.snapshots "
                     "ORDER BY committed_at DESC LIMIT 1").first()[0]


def run(spark: SparkSession, root: Path, month: dt.date | None, run_id: str) -> dict:
    """Build curated events for the whole history (month None) or one month; returns counts."""
    started = time.time()
    clickstream_dir = root / "clickstream"
    files = select_files(clickstream_dir, month)
    rows = _side_by_side(spark, clickstream_dir, files)

    type_map = spark.table(tables.EVENT_TYPE_MAP)
    products = read_contract(spark, root / "reference", PRODUCTS_CONTRACT,
                             [str(root / "reference" / "products.parquet")]) \
        .select("product_id", "category", "launched_on")

    period = F.coalesce(F.col("event_ts"), F.col("arrival_date").cast("timestamp"))
    if month is None:
        overwrite_events: Column = F.lit(True)
        overwrite_quarantine: Column = F.col("source_table") == "events"
    else:
        start, end = month_bounds(month)
        rows = rows.filter((period >= F.lit(start)) & (period < F.lit(end)))
        overwrite_events = (F.col("event_ts") >= F.lit(start)) & (F.col("event_ts") < F.lit(end))
        overwrite_quarantine = ((F.col("source_table") == "events")
                                & (F.col("period_ts") >= F.lit(start)) & (F.col("period_ts") < F.lit(end)))

    _check_event_types(spark, rows, type_map)

    # Not persisted: each write classifies the rows itself. Persisting every classified row
    # to local disk cost more than classifying twice (tuning log, attempt 5). What both
    # writes share is cached instead: the repeated id keys, a few hundred thousand longs.
    # The rows in scope are counted straight from the exports, so the reconciliation
    # below compares the two tables against an independent count.
    repeated = _repeated_keys(rows).cache()
    repeated.count()
    classified = _classify(rows, products, type_map, repeated)
    scope = rows.agg(F.count(F.lit(1)).alias("rows"),
                     F.sum(_arrived_late().cast("long")).alias("late")).first()
    in_scope, late_rows = scope["rows"], scope["late"] or 0

    curated = classified.filter(F.col("reason").isNull()).select(
        "event_id", "platform", "session_id", "customer_id", "product_id", "category",
        "event_type", "event_type_raw", "event_ts", "price_ghs", "device", "city", "referrer",
        "order_id", "app_version", "before_launch", "arrival_date", "source_file",
        F.lit(run_id).alias("run_id"))
    payload = [c for c in rows.columns]
    rejected = classified.filter(F.col("reason").isNotNull()).select(
        F.lit("events").alias("source_table"), "reason", "detail",
        F.concat_ws(":", "platform", "event_id").alias("record_key"), "period_ts",
        F.to_json(F.struct(*payload)).alias("payload"), "source_file",
        F.lit(run_id).alias("run_id"))

    curated.writeTo(tables.EVENTS).overwrite(overwrite_events)
    rejected.writeTo(tables.QUARANTINE).overwrite(overwrite_quarantine)
    repeated.unpersist()

    # Reconciliation: every row in scope is in exactly one of the two tables.
    events_scope = spark.table(tables.EVENTS)
    quarantine_scope = spark.table(tables.QUARANTINE).filter(F.col("source_table") == "events")
    if month is not None:
        events_scope = events_scope.filter(overwrite_events)
        quarantine_scope = quarantine_scope.filter(overwrite_quarantine)
    written_curated = events_scope.count()
    counts = {(r.reason, r.detail): r["count"] for r in
              quarantine_scope.groupBy("reason", "detail").count().collect()}
    written_quarantine = sum(counts.values())
    if written_curated + written_quarantine != in_scope:
        raise PipelineCheckError(
            f"reconciliation failed: {in_scope:,} rows in scope, {written_curated:,} curated + "
            f"{written_quarantine:,} quarantined = {written_curated + written_quarantine:,}")

    return {
        "rows_in_scope": in_scope, "rows_curated": written_curated,
        "rows_quarantined": written_quarantine, "seconds": round(time.time() - started, 1),
        "detail": {
            "files_read": len(files),
            "quarantine_by_reason": {f"{r}/{d}" if d else r: n
                                     for (r, d), n in sorted(counts.items(), key=str) if r},
            "warnings": {"arrived_more_than_7_days_late": late_rows},
            "snapshot_events": _snapshot_id(spark, tables.EVENTS),
            "snapshot_quarantine": _snapshot_id(spark, tables.QUARANTINE),
        },
    }
