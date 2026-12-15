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

Every table is created only if missing, so re-running never changes an existing layout;
layout changes are made with ALTER TABLE (partition evolution), not by re-creating.
"""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import types as T

EVENTS = "lake.curated.events"
QUARANTINE = "lake.curated.quarantine"
RUN_LOG = "lake.ops.run_log"
EVENT_TYPE_MAP = "lake.config.event_type_map"
ORDER_LINES = "lake.curated.order_lines"
BULK_BUYERS = "lake.config.bulk_buyers"

# data_findings.md, "One bulk buyer is a third of all revenue" (D53).
BULK_BUYER_ROWS = [(100001, "20-200 units per line; 35.41% of net revenue (D53)")]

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
]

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
        if name in _WRITE_ORDER:
            _ensure_write_order(spark, name, _WRITE_ORDER[name])
        if exists:
            continue
        if name == BULK_BUYERS:
            schema = T.StructType([T.StructField("customer_id", T.LongType(), False),
                                   T.StructField("note", T.StringType(), True)])
            spark.createDataFrame(BULK_BUYER_ROWS, schema).writeTo(BULK_BUYERS).append()
        if name == EVENT_TYPE_MAP:
            schema = T.StructType([T.StructField(c, T.StringType(), False)
                                   for c in ("platform", "event_type_raw", "event_type")])
            spark.createDataFrame(EVENT_TYPE_MAP_ROWS, schema).writeTo(EVENT_TYPE_MAP).append()
    return created
