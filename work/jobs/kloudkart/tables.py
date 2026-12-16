"""Iceberg tables the pipeline writes, in the catalog `lake`, and how they are created.

Layout decisions (recorded in decisions/, measured in runtime_report.md):
  curated.events      partitioned by months(event_ts), files sorted by event_ts,
                      8 MiB Parquet row groups so min/max statistics can skip inside a month
  curated.order_lines one row per order line (latest export), partitioned by
                      months(order_ts_corrected), files sorted by order_ts_corrected
  curated.quarantine  partitioned by source table and months(period_ts), so a single-month
                      reprocess can replace one month of one source's rejects atomically
  ops.run_log         one row per stage start and end; answers "did a run finish?"
  config.event_type_map  old-platform event type names mapped to the new ones
  config.bulk_buyers  customers whose order lines are flagged is_bulk_buyer
  config.data_gaps    days with missing data, left out of comparison windows
  curated.promotion_windows      one row per promotion window and comparison window
  curated.promotion_performance  one row per promotion: window, baseline, ratios, flags

Every table is created only if missing, so re-running never changes an existing layout;
layout changes are made with ALTER TABLE (partition evolution), not by re-creating.
"""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T


def _as_date(column: str):
    """A yyyy-MM-dd text column as DATE, same name."""
    return F.to_date(column).alias(column)

EVENTS = "lake.curated.events"
QUARANTINE = "lake.curated.quarantine"
RUN_LOG = "lake.ops.run_log"
EVENT_TYPE_MAP = "lake.config.event_type_map"
ORDER_LINES = "lake.curated.order_lines"
BULK_BUYERS = "lake.config.bulk_buyers"
DATA_GAPS = "lake.config.data_gaps"
PROMOTION_WINDOWS = "lake.curated.promotion_windows"
PROMOTION_PERFORMANCE = "lake.curated.promotion_performance"

# data_findings.md, "One bulk buyer is a third of all revenue" (D53).
BULK_BUYER_ROWS = [(100001, "20-200 units per line; 35.41% of net revenue (D53)")]

# data_findings.md, "No events for two days at the platform switch" (D07, D36).
DATA_GAP_ROWS = [("2025-07-12", "platform switch-over: 258 events, 36 orders (D36)"),
                 ("2025-07-13", "platform switch-over: 87 events, 0 orders (D36)")]

# (platform, type as exported, curated type). The new platform's names win: it is current
# and holds most of the data (data_findings.md, "Event types renamed").
EVENT_TYPE_MAP_ROWS = [
    ("v1", "page_view", "view"), ("v1", "cart_add", "add_to_cart"),
    ("v1", "purchase", "purchase"), ("v1", "wishlist", "wishlist"), ("v1", "search", "search"),
    ("v2", "view", "view"), ("v2", "add_to_cart", "add_to_cart"),
    ("v2", "purchase", "purchase"), ("v2", "wishlist", "wishlist"), ("v2", "search", "search"),
]

_DDL = {
    EVENTS: f"""
        CREATE TABLE {EVENTS} (
            event_id        STRING,
            platform        STRING        COMMENT 'v1 = old platform, v2 = new platform',
            session_id      STRING,
            customer_id     BIGINT        COMMENT 'NULL = anonymous (v2 exports 0 for anonymous)',
            product_id      INT,
            category        STRING        COMMENT 'from the products table at write time',
            event_type      STRING        COMMENT 'mapped through config.event_type_map',
            event_type_raw  STRING        COMMENT 'as exported',
            event_ts        TIMESTAMP     COMMENT 'UTC',
            price_ghs       DECIMAL(12,2) COMMENT 'v2 pesewas / 100',
            device          STRING,
            city            STRING,
            referrer        STRING,
            order_id        STRING,
            app_version     STRING,
            before_launch   BOOLEAN       COMMENT 'event date before the product launch date',
            arrival_date    DATE          COMMENT 'v1: first day of the folder month; v2: ingest_date',
            source_file     STRING,
            run_id          STRING)
        USING iceberg
        PARTITIONED BY (months(event_ts))
        TBLPROPERTIES ('format-version' = '2',
                       'write.distribution-mode' = 'hash',
                       'write.parquet.row-group-size-bytes' = '8388608')""",
    ORDER_LINES: f"""
        CREATE TABLE {ORDER_LINES} (
            order_id            STRING,
            line_no             INT,
            customer_id         BIGINT        COMMENT 'v2 exports text (C0161490): digits kept (D20)',
            product_id          INT,
            category            STRING        COMMENT 'from the products table at write time',
            quantity            INT,
            unit_price_ghs      DECIMAL(12,2),
            discount_ghs        DECIMAL(12,2) COMMENT 'use this one: as exported, or as corrected by Finance',
            discount_exported_ghs DECIMAL(12,2) COMMENT 'as exported',
            corrected_on        DATE          COMMENT 'raised_on of the Finance correction applied; NULL = none',
            correction_reason   STRING        COMMENT 'Finance reason for the correction applied; NULL = none',
            promo_code          STRING,
            order_ts            TIMESTAMP     COMMENT 'as exported (UTC)',
            order_ts_corrected  TIMESTAMP     COMMENT 'app clock fix applied; use this one',
            clock_fix_applied   BOOLEAN       COMMENT 'order_ts_corrected = order_ts - 1 hour',
            clock_fix_ambiguous BOOLEAN       COMMENT 'app, no purchase event, stamped 1 May 2026 00:00-00:59: not shifted',
            channel             STRING,
            city                STRING,
            status              STRING        COMMENT 'from the latest export holding the line',
            is_bulk_buyer       BOOLEAN       COMMENT 'customer in config.bulk_buyers',
            before_launch       BOOLEAN       COMMENT 'order date before the product launch date',
            export_date         DATE          COMMENT 'export the line was taken from (the latest)',
            exported_at         TIMESTAMP,
            schema_version      STRING        COMMENT 'v1 numeric customer id, v2 text customer id',
            source_file         STRING,
            run_id              STRING)
        USING iceberg
        PARTITIONED BY (months(order_ts_corrected))
        TBLPROPERTIES ('format-version' = '2',
                       'write.distribution-mode' = 'hash')""",
    QUARANTINE: f"""
        CREATE TABLE {QUARANTINE} (
            source_table   STRING    COMMENT 'events, order_lines, corrections',
            reason         STRING,
            detail         STRING,
            record_key     STRING,
            period_ts      TIMESTAMP COMMENT 'the time that decides which month a reject belongs to',
            payload        STRING    COMMENT 'the rejected row as JSON',
            source_file    STRING,
            run_id         STRING)
        USING iceberg
        PARTITIONED BY (source_table, months(period_ts))
        TBLPROPERTIES ('format-version' = '2')""",
    RUN_LOG: f"""
        CREATE TABLE {RUN_LOG} (
            run_id          STRING,
            stage           STRING,
            mode            STRING    COMMENT 'full or month',
            month           STRING    COMMENT 'YYYY-MM for a single-month run',
            status          STRING    COMMENT 'started, succeeded, failed',
            logged_at       TIMESTAMP,
            seconds         DOUBLE,
            rows_in_scope   BIGINT,
            rows_curated    BIGINT,
            rows_quarantined BIGINT,
            detail          STRING    COMMENT 'JSON: quarantine by reason, warnings, snapshot ids',
            message         STRING,
            spark_app_id    STRING)
        USING iceberg
        TBLPROPERTIES ('format-version' = '2')""",
    EVENT_TYPE_MAP: f"""
        CREATE TABLE {EVENT_TYPE_MAP} (
            platform        STRING,
            event_type_raw  STRING,
            event_type      STRING)
        USING iceberg
        TBLPROPERTIES ('format-version' = '2')""",
    DATA_GAPS: f"""
        CREATE TABLE {DATA_GAPS} (
            gap_date        DATE,
            note            STRING)
        USING iceberg
        TBLPROPERTIES ('format-version' = '2')""",
    PROMOTION_WINDOWS: f"""
        CREATE TABLE {PROMOTION_WINDOWS} (
            promo_code          STRING,
            window_kind         STRING    COMMENT 'promotion, or comparison',
            weeks_before        INT       COMMENT '0 for the promotion window, 1-4 for comparison windows',
            window_start        TIMESTAMP COMMENT 'UTC (Ghana local time is UTC+0)',
            window_end          TIMESTAMP COMMENT 'exclusive',
            category            STRING    COMMENT 'category compared; NULL = all (Black Friday)',
            dropped_reason      STRING    COMMENT 'NULL = used; before_history, overlaps_promotion, data_gap',
            orders              BIGINT    COMMENT 'cancelled lines left out',
            orders_excl_bulk    BIGINT,
            net_revenue_ghs     DECIMAL(18,2) COMMENT 'quantity x unit price - discount (corrected); cancelled left out',
            net_revenue_excl_bulk_ghs DECIMAL(18,2),
            bulk_net_revenue_ghs DECIMAL(18,2),
            pending_net_revenue_ghs DECIMAL(18,2),
            views               BIGINT,
            cart_adds           BIGINT,
            purchases           BIGINT,
            run_id              STRING)
        USING iceberg
        TBLPROPERTIES ('format-version' = '2')""",
    PROMOTION_PERFORMANCE: f"""
        CREATE TABLE {PROMOTION_PERFORMANCE} (
            promo_code              STRING,
            promo_name              STRING,
            category                STRING    COMMENT 'NULL = all categories (Black Friday)',
            discount_pct            INT,
            starts_at               TIMESTAMP COMMENT 'UTC (Ghana local time is UTC+0)',
            ends_at                 TIMESTAMP,
            revenue_ratio           DOUBLE    COMMENT 'HEADLINE: window net revenue / median comparison window, bulk buyer left out',
            revenue_ratio_incl_bulk DOUBLE,
            orders_ratio            DOUBLE    COMMENT 'bulk buyer left out',
            views_ratio             DOUBLE,
            cart_adds_ratio         DOUBLE,
            purchases_ratio         DOUBLE,
            comparison_windows      INT       COMMENT 'comparison weeks used (of 4)',
            baseline_status         STRING    COMMENT 'ok, weak (exactly 2 windows) or no baseline (fewer than 2)',
            provisional             BOOLEAN   COMMENT 'own window or pooled baseline more than 50% pending by revenue',
            note                    STRING    COMMENT 'plain-language warnings for the reader',
            net_revenue_ghs         DECIMAL(18,2),
            net_revenue_excl_bulk_ghs DECIMAL(18,2),
            baseline_net_revenue_excl_bulk_ghs DECIMAL(18,2) COMMENT 'median of the comparison windows',
            baseline_net_revenue_ghs DECIMAL(18,2),
            bulk_buyer_share_pct    DOUBLE    COMMENT 'bulk buyer share of the window net revenue',
            orders                  BIGINT,
            orders_excl_bulk        BIGINT,
            views                   BIGINT,
            cart_adds               BIGINT,
            purchases               BIGINT,
            pct_pending_revenue     DOUBLE    COMMENT 'own window',
            baseline_pct_pending_revenue DOUBLE COMMENT 'comparison windows pooled',
            comparison_weeks_dropped STRING   COMMENT 'e.g. 1:overlaps_promotion',
            run_id                  STRING)
        USING iceberg
        TBLPROPERTIES ('format-version' = '2')""",
    BULK_BUYERS: f"""
        CREATE TABLE {BULK_BUYERS} (
            customer_id     BIGINT,
            note            STRING)
        USING iceberg
        TBLPROPERTIES ('format-version' = '2')""",
}

# Columns added after a table was first created: (table, column, type, position, comment).
# Added with ALTER TABLE ... ADD COLUMN (Iceberg schema evolution: metadata only, no data
# file rewritten; iceberg.apache.org/docs/1.11.0/spark-ddl/, "ALTER TABLE ... ADD COLUMN").
_ADDED_COLUMNS = [
    (ORDER_LINES, "discount_exported_ghs", "DECIMAL(12,2)", "AFTER discount_ghs", "as exported"),
    (ORDER_LINES, "corrected_on", "DATE", "AFTER discount_exported_ghs",
     "raised_on of the Finance correction applied; NULL = none"),
    # Mid-lab change request (16 Dec): Finance wants every corrected row to say why. Added as
    # metadata only, not backfilled: lines corrected before the change read NULL until the
    # corrections stage next runs for their month (Kemoko's decision).
    (ORDER_LINES, "correction_reason", "STRING", "AFTER corrected_on",
     "Finance reason for the correction applied; NULL = none"),
]

# Partition layout each table must have; ensure_tables replaces a different single field
# with it (metadata only; files already written keep their layout). History for
# order_lines (work/evidence/mid_lab/): the mid-lab change request moved it from months to
# days on 16 Dec; the layout experiment (work/evidence/layout/) then measured no gain for
# the 90-day query and a 61 % slower two-year query, and Kemoko moved it back to months the
# same day. Iceberg reused the original spec (id 0), so the history files never changed layout.
_PARTITION_TARGET = {ORDER_LINES: "months(order_ts_corrected)"}
# Tables whose files written under an earlier layout compaction may rewrite into the current
# one (order_lines: March and September 2026, written by day on 16 Dec). For any other table,
# compaction is limited to months already in the current layout (jobs/maintenance.py).
COMPACT_OLD_LAYOUTS = {ORDER_LINES}

# Write order per curated table: rows of one month go to the same write tasks (hash on
# the month partition) and are sorted by this column within each task.
_WRITE_ORDER = {EVENTS: "event_ts", ORDER_LINES: "order_ts_corrected"}


def _ensure_write_order(spark: SparkSession, table: str, column: str) -> None:
    """Rows of one month go to the same write tasks (hash on the month partition) and are
    sorted by <column> within each task. Iceberg SQL extension; sets
    write.distribution-mode = hash (iceberg.apache.org/docs/1.11.0/spark-ddl/, "ALTER
    TABLE ... WRITE"). Replaced the global sort (WRITE ORDERED BY = range) in tuning
    attempt 6: the range write sampled every classified row before shuffling it.
    Runs only when the table is not set up this way yet, so no metadata churn per run."""
    props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    if props.get("write.distribution-mode") != "hash" or column not in props.get("sort-order", ""):
        spark.sql(f"ALTER TABLE {table} WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY {column}")


def _partition_fields(spark: SparkSession, table: str) -> list[str]:
    """The current spec's partition transforms, as DESCRIBE TABLE lists them (Part 0, ...)."""
    return [r.data_type for r in spark.sql(f"DESCRIBE TABLE {table}").collect()
            if r.col_name.startswith("Part ")]


def _ensure_partitions(spark: SparkSession, table: str, target: str) -> None:
    """Make <target> the table's only partition field; a no-op when it already is."""
    fields = _partition_fields(spark, table)
    if fields == [target]:
        return
    if len(fields) != 1:
        raise RuntimeError(f"{table}: expected one partition field, found {fields}")
    spark.sql(f"ALTER TABLE {table} REPLACE PARTITION FIELD {fields[0]} WITH {target}")


def current_snapshot_id(spark: SparkSession, table: str) -> int:
    """current_snapshot_id <spark> <table>: the snapshot the table's main branch points at.

    Read from the refs metadata table, not "latest committed_at" in snapshots: after a
    rollback the latest committed snapshot is no longer the current one.
    """
    row = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()
    if row is None:
        raise RuntimeError(f"{table} has no main branch (no snapshot yet)")
    return row[0]


def ensure_tables(spark: SparkSession) -> list[str]:
    """ensure_tables <spark>: create any missing namespace and table; returns the tables created."""
    created = []
    for namespace in ("lake.curated", "lake.ops", "lake.config"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    for name, ddl in _DDL.items():
        exists = spark.catalog.tableExists(name)
        if not exists:
            spark.sql(ddl)
            created.append(name)
        if exists:
            have = {f.name for f in spark.table(name).schema.fields}
            for table, column, dtype, position, comment in _ADDED_COLUMNS:
                if table == name and column not in have:
                    spark.sql(f"ALTER TABLE {name} ADD COLUMN {column} {dtype} "
                              f"COMMENT '{comment}' {position}")
        if name in _PARTITION_TARGET:
            _ensure_partitions(spark, name, _PARTITION_TARGET[name])
        if name in _WRITE_ORDER:
            _ensure_write_order(spark, name, _WRITE_ORDER[name])
        if exists:
            continue
        if name == DATA_GAPS:
            schema = T.StructType([T.StructField("gap_date", T.StringType(), False),
                                   T.StructField("note", T.StringType(), True)])
            spark.createDataFrame(DATA_GAP_ROWS, schema) \
                .select(_as_date("gap_date"), "note").writeTo(DATA_GAPS).append()
        if name == BULK_BUYERS:
            schema = T.StructType([T.StructField("customer_id", T.LongType(), False),
                                   T.StructField("note", T.StringType(), True)])
            spark.createDataFrame(BULK_BUYER_ROWS, schema).writeTo(BULK_BUYERS).append()
        if name == EVENT_TYPE_MAP:
            schema = T.StructType([T.StructField(c, T.StringType(), False)
                                   for c in ("platform", "event_type_raw", "event_type")])
            spark.createDataFrame(EVENT_TYPE_MAP_ROWS, schema).writeTo(EVENT_TYPE_MAP).append()
    return created
