"""Read-only data diagnosis of a generated export folder.

Usage:
    ./scripts/submit.sh diagnosis/diagnose.py /home/jovyan/data/dev > work/evidence/diagnosis/checks_dev.txt
    # one or more checks on the copy staged by the last full run:
    ./scripts/submit.sh diagnosis/diagnose.py /home/jovyan/data/history --reuse-staged --only D49

Runs every check below as Spark SQL and prints each result under its check id.
Check ids (D01..) follow the order the checks were written, not how dangerous a
finding is; ranking is done in data_findings.md.

The exports are evidence and are only read. To avoid re-listing ~9,200 small files
for every check, the run first reads them once and writes a side-by-side copy of the
clickstream and order lines as plain Parquet to a scratch folder in the lake volume
(STAGING_ROOT, overwritten each run, never queried by anyone else); every check then
reads that copy. Per-check times printed here are therefore not pipeline timings.
(Caching instead was tried first: at full size it did not fit in memory and spilled;
see work/evidence/diagnosis/checks_history_run1_cache_spilled_stopped.txt.)

Views (built in register_views):
  events        both platforms side by side with comparable columns (staged copy)
  ol            order lines from every export, both schema versions (staged copy)
  ol_latest     the most recent export of each order line
  products, promotions, corrections   reference data as read (CSV rows keep _corrupt)
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from pyspark.sql import types as T

from kloudkart.session import build_spark
from kloudkart.sources import (CLICKSTREAM_CONTRACTS, CORRECTIONS_SCHEMA, ORDER_CONTRACTS,
                               PRODUCTS_CONTRACT, PROMOTIONS_SCHEMA, classify_files,
                               read_contract, read_csv_permissive)

# The history's own boundaries, from the brief: 1 Oct 2024 to 30 Sep 2026 inclusive.
HISTORY_START = "TIMESTAMP '2024-10-01 00:00:00'"
HISTORY_END_EXCLUSIVE = "TIMESTAMP '2026-10-01 00:00:00'"

# Scratch copies for the checks, one folder per export folder name (dev, history).
STAGING_ROOT = Path("/home/jovyan/lake/scratch/diagnosis")


def register_views(spark, root: Path, reuse_staged: bool = False) -> None:
    """register_views <spark> <root> [reuse_staged]: create the check views.

    Stages the raw exports first, unless reuse_staged is set: then the staged copy from
    the last full run is read with the schema saved beside it.
    """
    register_reference_views(spark, root)
    staging = STAGING_ROOT / root.name
    if reuse_staged:
        for name in ("events", "ol"):
            schema = T.StructType.fromJson(json.loads((staging / f"{name}.schema.json").read_text()))
            spark.read.schema(schema).parquet(str(staging / name)).createOrReplaceTempView(name)
            print(f"# reused staged {name} at {staging / name}")
    else:
        stage_exports(spark, root, staging)
    # The most recent export of each order line, used where a check needs one copy per line.
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW ol_latest AS
        SELECT * FROM (
            SELECT *, row_number() OVER (PARTITION BY order_id, line_no
                                         ORDER BY export_date DESC, exported_at DESC) AS rn
            FROM ol) WHERE rn = 1
    """)


def register_reference_views(spark, root: Path) -> None:
    """register_reference_views <spark> <root>: products, promotions and corrections, as read."""
    products_dir = root / "reference"
    read_contract(spark, products_dir, PRODUCTS_CONTRACT,
                  [str(products_dir / "products.parquet")]).createOrReplaceTempView("products")
    read_csv_permissive(spark, root / "reference" / "promotions.csv", PROMOTIONS_SCHEMA) \
        .createOrReplaceTempView("promotions")
    read_csv_permissive(spark, root / "corrections" / "finance_corrections.csv",
                        CORRECTIONS_SCHEMA).createOrReplaceTempView("corrections")


def stage_exports(spark, root: Path, staging: Path) -> None:
    """stage_exports <spark> <root> <staging>: read the exports once into a compact Parquet copy."""
    for dataset, contracts, prefix in (("clickstream", CLICKSTREAM_CONTRACTS, "ev"),
                                       ("orders", ORDER_CONTRACTS, "ol")):
        groups = classify_files(root / dataset, contracts)
        for number, contract in enumerate(contracts, 1):
            read_contract(spark, root / dataset, contract, groups[contract]) \
                .createOrReplaceTempView(f"{prefix}_v{number}")

    # Both platforms side by side. Two working assumptions, each tested by a check:
    #  - old-platform timestamps carry no zone and are read as UTC (Ghana is UTC+0): D13
    #  - new-platform prices are pesewas, so /100 gives cedis: D21
    # The folder columns (folder_year, folder_month, ingest_date) are kept for D11 and D12.
    events_raw = spark.sql("""
        SELECT 'v1' AS platform, event_id, session_id, customer_id, product_id, event_type,
               CAST(event_ts AS TIMESTAMP) AS event_ts_utc,
               CAST(price_ghs AS DECIMAL(12, 2)) AS price_ghs,
               device, city, referrer, order_id, CAST(NULL AS STRING) AS app_version,
               year AS folder_year, month AS folder_month, CAST(NULL AS DATE) AS ingest_date,
               source_file
        FROM ev_v1
        UNION ALL
        SELECT 'v2', event_id, session_id, customer_id, product_id, event_type,
               event_ts, CAST(price_pesewas / 100 AS DECIMAL(12, 2)),
               device, city, referrer, order_id, app_version,
               NULL, NULL, ingest_date, source_file
        FROM ev_v2
    """)
    # Order lines from both versions; customer_id kept as text because v2 writes it as text.
    ol_raw = spark.sql("""
        SELECT 'v1' AS schema_version, order_id, line_no, CAST(customer_id AS STRING) AS customer_id,
               product_id, quantity, unit_price_ghs, discount_ghs, promo_code, order_ts,
               channel, city, status, exported_at, export_date, source_file
        FROM ol_v1
        UNION ALL
        SELECT 'v2', order_id, line_no, customer_id, product_id, quantity, unit_price_ghs,
               discount_ghs, promo_code, order_ts, channel, city, status, exported_at,
               export_date, source_file
        FROM ol_v2
    """)
    # Read the exports once; every check then scans this compact copy. The schema is saved
    # beside it so --reuse-staged reads it back with an explicit schema too.
    for name, frame in (("events", events_raw), ("ol", ol_raw)):
        target = str(staging / name)
        frame.write.mode("overwrite").parquet(target)
        (staging / f"{name}.schema.json").write_text(frame.schema.json())
        spark.read.schema(frame.schema).parquet(target).createOrReplaceTempView(name)
        print(f"# staged {name}: {spark.table(name).count():,} rows at {target}")


# (check id, what it asks, SQL). Every query only reads the views above.
CHECKS: list[tuple[str, str, str]] = [
    # ---------------------------------------------------------------- volumes
    ("D01", "Events per calendar month (event time, UTC) by platform", """
        SELECT date_format(event_ts_utc, 'yyyy-MM') AS event_month,
               count_if(platform = 'v1') AS v1_rows, count_if(platform = 'v2') AS v2_rows,
               count(*) AS total_rows
        FROM events GROUP BY 1 ORDER BY 1"""),
    ("D02", "Clickstream files and rows by file-name kind (digits replaced by N)", """
        SELECT platform,
               regexp_replace(regexp_extract(source_file, '[^/]+$', 0), '[0-9]+', 'N') AS file_kind,
               count(DISTINCT source_file) AS files, count(*) AS rows
        FROM events GROUP BY 1, 2 ORDER BY 1, 2"""),
    ("D03", "Order lines per export and order month", """
        SELECT export_date, schema_version, date_format(order_ts, 'yyyy-MM') AS order_month,
               count(*) AS lines, count(DISTINCT order_id) AS orders
        FROM ol GROUP BY 1, 2, 3 ORDER BY 1, 3"""),

    # ---------------------------------------------------------------- duplicates
    ("D04", "Repeated event_id within a platform: identical copies vs differing content", """
        WITH g AS (
            SELECT platform, event_id, count(*) AS n,
                   count(DISTINCT xxhash64(session_id, customer_id, product_id, event_type,
                         event_ts_utc, price_ghs, device, city, referrer, order_id,
                         app_version)) AS variants
            FROM events GROUP BY 1, 2 HAVING count(*) > 1)
        SELECT platform, count(*) AS repeated_ids, sum(n - 1) AS extra_rows,
               count_if(variants = 1) AS ids_all_copies_identical,
               count_if(variants > 1) AS ids_copies_differ, max(n) AS max_copies
        FROM g GROUP BY 1 ORDER BY 1"""),
    ("D05", "Rows of repeated event_ids by file kind (where do the extra copies sit?)", """
        WITH rep AS (SELECT platform, event_id FROM events GROUP BY 1, 2 HAVING count(*) > 1)
        SELECT e.platform,
               regexp_replace(regexp_extract(e.source_file, '[^/]+$', 0), '[0-9]+', 'N') AS file_kind,
               count(*) AS rows
        FROM events e JOIN rep USING (platform, event_id)
        GROUP BY 1, 2 ORDER BY 1, 2"""),
    ("D06", "Old/new platform overlap: same product, customer and second on both platforms "
            "(no rows = no overlap; see D07 and D36 for the boundary)", """
        WITH a AS (SELECT * FROM events WHERE platform = 'v1'),
             b AS (SELECT * FROM events WHERE platform = 'v2')
        SELECT a.event_type AS v1_type, b.event_type AS v2_type, count(*) AS matched_pairs,
               min(a.event_ts_utc) AS first_match, max(a.event_ts_utc) AS last_match
        FROM a JOIN b
          ON a.product_id = b.product_id AND a.event_ts_utc = b.event_ts_utc
         AND a.customer_id <=> b.customer_id
        GROUP BY 1, 2 ORDER BY 3 DESC"""),
    ("D07", "Platform boundaries: first and last event time on each", """
        SELECT platform, min(event_ts_utc) AS first_event, max(event_ts_utc) AS last_event,
               count(*) AS rows
        FROM events GROUP BY 1 ORDER BY 1"""),
    ("D08", "Order lines in more than one export: identical, status-only change, other change", """
        WITH g AS (
            SELECT order_id, line_no, count(*) AS copies,
                   count(DISTINCT xxhash64(customer_id, product_id, quantity, unit_price_ghs,
                         discount_ghs, promo_code, order_ts, channel, city, status)) AS variants,
                   count(DISTINCT xxhash64(customer_id, product_id, quantity, unit_price_ghs,
                         discount_ghs, promo_code, order_ts, channel, city)) AS variants_ex_status
            FROM ol GROUP BY 1, 2 HAVING count(*) > 1)
        SELECT count(*) AS repeated_lines, sum(copies - 1) AS extra_rows,
               count_if(variants = 1) AS identical,
               count_if(variants > 1 AND variants_ex_status = 1) AS status_only_changed,
               count_if(variants_ex_status > 1) AS other_columns_changed, max(copies) AS max_copies
        FROM g"""),
    ("D09", "Status sequence of order lines seen in more than one export", """
        WITH g AS (
            SELECT order_id, line_no,
                   concat_ws(' > ', transform(array_sort(collect_list(struct(export_date, status))),
                                              x -> x.status)) AS status_path
            FROM ol GROUP BY 1, 2 HAVING count(*) > 1)
        SELECT status_path, count(*) AS lines FROM g GROUP BY 1 ORDER BY 2 DESC"""),

    # ---------------------------------------------------------------- time ranges
    ("D10", "Events outside the history window, by platform", f"""
        SELECT platform, count_if(event_ts_utc < {HISTORY_START}) AS before_start,
               count_if(event_ts_utc >= {HISTORY_END_EXCLUSIVE}) AS after_end,
               count_if(event_ts_utc IS NULL) AS no_time, count(*) AS rows
        FROM events GROUP BY 1 ORDER BY 1"""),
    ("D11", "Old platform: folder month vs event month", """
        SELECT folder_year, folder_month, date_format(event_ts_utc, 'yyyy-MM') AS event_month,
               count(*) AS rows
        FROM events WHERE platform = 'v1' GROUP BY 1, 2, 3 ORDER BY 1, 2, 3"""),
    ("D12", "New platform: days from event date to ingest date", """
        SELECT datediff(ingest_date, to_date(event_ts_utc)) AS lag_days, count(*) AS rows
        FROM events WHERE platform = 'v2' GROUP BY 1 ORDER BY 1"""),
    ("D13", "Hour of day of events (UTC), by platform: does the old platform look shifted?", """
        SELECT hour(event_ts_utc) AS hour_utc, count_if(platform = 'v1') AS v1_rows,
               count_if(platform = 'v2') AS v2_rows
        FROM events GROUP BY 1 ORDER BY 1"""),
    ("D14", "Order times: range, outside the window, exported before ordered", f"""
        SELECT schema_version, min(order_ts) AS first_order, max(order_ts) AS last_order,
               count_if(CAST(order_ts AS TIMESTAMP) < {HISTORY_START}) AS before_start,
               count_if(CAST(order_ts AS TIMESTAMP) >= {HISTORY_END_EXCLUSIVE}) AS after_end,
               count_if(exported_at < order_ts) AS exported_before_ordered,
               count_if(order_ts IS NULL) AS no_time, count(*) AS lines
        FROM ol GROUP BY 1 ORDER BY 1"""),

    # ---------------------------------------------------------------- values
    ("D15", "Event column values by platform (type, device, referrer, city)", """
        SELECT platform, 'event_type' AS col, event_type AS value, count(*) AS rows FROM events GROUP BY 1, 3
        UNION ALL SELECT platform, 'device', device, count(*) FROM events GROUP BY 1, 3
        UNION ALL SELECT platform, 'referrer', referrer, count(*) FROM events GROUP BY 1, 3
        UNION ALL SELECT platform, 'city', city, count(*) FROM events GROUP BY 1, 3
        ORDER BY 2, 3, 1"""),
    ("D16", "Order column values by schema version (channel, status, city)", """
        SELECT schema_version, 'channel' AS col, channel AS value, count(*) AS lines FROM ol GROUP BY 1, 3
        UNION ALL SELECT schema_version, 'status', status, count(*) FROM ol GROUP BY 1, 3
        UNION ALL SELECT schema_version, 'city', city, count(*) FROM ol GROUP BY 1, 3
        ORDER BY 2, 3, 1"""),
    ("D17", "Missing values per event column, by platform", """
        SELECT platform, count(*) AS rows,
               count_if(event_id IS NULL) AS event_id, count_if(session_id IS NULL) AS session_id,
               count_if(customer_id IS NULL) AS customer_id, count_if(product_id IS NULL) AS product_id,
               count_if(event_type IS NULL) AS event_type, count_if(event_ts_utc IS NULL) AS event_ts,
               count_if(price_ghs IS NULL) AS price, count_if(device IS NULL) AS device,
               count_if(city IS NULL) AS city, count_if(referrer IS NULL) AS referrer,
               count_if(order_id IS NULL) AS order_id, count_if(app_version IS NULL) AS app_version
        FROM events GROUP BY 1 ORDER BY 1"""),
    ("D18", "Missing values per order-line column, by schema version", """
        SELECT schema_version, count(*) AS lines,
               count_if(order_id IS NULL) AS order_id, count_if(line_no IS NULL) AS line_no,
               count_if(customer_id IS NULL) AS customer_id, count_if(product_id IS NULL) AS product_id,
               count_if(quantity IS NULL) AS quantity, count_if(unit_price_ghs IS NULL) AS unit_price,
               count_if(discount_ghs IS NULL) AS discount, count_if(promo_code IS NULL) AS promo_code,
               count_if(order_ts IS NULL) AS order_ts, count_if(channel IS NULL) AS channel,
               count_if(city IS NULL) AS city, count_if(status IS NULL) AS status
        FROM ol GROUP BY 1 ORDER BY 1"""),
    ("D19", "Customer id formats: events and order lines", """
        SELECT 'orders' AS source, schema_version AS version,
               regexp_replace(customer_id, '[0-9]', '9') AS id_shape, count(*) AS rows
        FROM ol GROUP BY 1, 2, 3
        UNION ALL
        SELECT 'events', platform, regexp_replace(CAST(customer_id AS STRING), '[0-9]', '9'), count(*)
        FROM events GROUP BY 1, 2, 3
        ORDER BY 1, 2, 4 DESC"""),
    ("D20", "Do new-format order customer ids (C + digits) match old numeric ids?", """
        WITH v1 AS (SELECT DISTINCT customer_id AS id FROM ol WHERE schema_version = 'v1'),
             v2 AS (SELECT DISTINCT CAST(CAST(regexp_extract(customer_id, '^C([0-9]+)$', 1) AS BIGINT)
                                         AS STRING) AS id
                    FROM ol WHERE schema_version = 'v2'),
             ev AS (SELECT DISTINCT CAST(customer_id AS STRING) AS id FROM events
                    WHERE customer_id IS NOT NULL)
        SELECT (SELECT count(*) FROM v1) AS v1_customers, (SELECT count(*) FROM v2) AS v2_customers,
               (SELECT count(*) FROM v2 JOIN v1 USING (id)) AS v2_numeric_part_found_in_v1,
               (SELECT count(*) FROM v2 JOIN ev USING (id)) AS v2_numeric_part_found_in_events,
               (SELECT count(*) FROM v1 JOIN ev USING (id)) AS v1_found_in_events"""),

    # ---------------------------------------------------------------- money
    ("D21", "Event price vs product list price, by platform and event type", """
        SELECT e.platform, e.event_type, count(*) AS rows,
               count_if(e.price_ghs = p.list_price_ghs) AS equals_list,
               count_if(e.price_ghs IS NULL) AS no_price,
               round(min(e.price_ghs / p.list_price_ghs), 3) AS min_ratio,
               round(percentile_approx(e.price_ghs / p.list_price_ghs, 0.5), 3) AS median_ratio,
               round(max(e.price_ghs / p.list_price_ghs), 3) AS max_ratio,
               count_if(e.price_ghs / p.list_price_ghs > 1.5) AS ratio_over_1_5,
               count_if(e.price_ghs / p.list_price_ghs < 0.5) AS ratio_under_0_5
        FROM events e JOIN products p USING (product_id)
        GROUP BY 1, 2 ORDER BY 1, 2"""),
    ("D22", "Order-line amounts: impossible or suspicious values", """
        SELECT l.schema_version, count(*) AS lines,
               count_if(l.quantity <= 0) AS qty_zero_or_less,
               count_if(l.unit_price_ghs <= 0) AS price_zero_or_less,
               count_if(l.discount_ghs < 0) AS discount_negative,
               count_if(l.discount_ghs > l.unit_price_ghs * l.quantity) AS discount_over_gross,
               count_if(l.unit_price_ghs <> p.list_price_ghs) AS price_differs_from_list,
               round(min(l.unit_price_ghs / p.list_price_ghs), 3) AS min_price_ratio,
               round(max(l.unit_price_ghs / p.list_price_ghs), 3) AS max_price_ratio,
               max(l.quantity) AS max_qty
        FROM ol l LEFT JOIN products p USING (product_id)
        GROUP BY 1 ORDER BY 1"""),
    ("D23", "Promo code vs discount, by channel and schema version (latest copy of each line)", """
        SELECT schema_version, channel,
               count_if(promo_code IS NOT NULL) AS promo_lines,
               count_if(promo_code IS NOT NULL AND discount_ghs = 0) AS promo_lines_zero_discount,
               count_if(promo_code IS NULL AND discount_ghs > 0) AS no_promo_but_discount,
               count(*) AS lines
        FROM ol_latest GROUP BY 1, 2 ORDER BY 1, 2"""),

    # ---------------------------------------------------------------- references
    ("D24", "Product ids that are not in the catalogue (missing product ids counted apart, by type)", """
        SELECT 'events' AS source, platform AS version, event_type,
               count_if(product_id IS NOT NULL) AS unknown_id_rows,
               count(DISTINCT product_id) AS distinct_unknown_ids,
               count_if(product_id IS NULL) AS no_product_id_rows
        FROM events e LEFT ANTI JOIN products p USING (product_id) GROUP BY 1, 2, 3
        UNION ALL
        SELECT 'order lines', schema_version, NULL, count_if(product_id IS NOT NULL),
               count(DISTINCT product_id), count_if(product_id IS NULL)
        FROM ol l LEFT ANTI JOIN products p USING (product_id) GROUP BY 1, 2, 3
        ORDER BY 1, 2, 3"""),
    ("D25", "Promo codes on order lines vs the promotion calendar (latest copy of each line)", """
        SELECT CASE WHEN p.promo_code IS NULL THEN 'code not in calendar'
                    WHEN CAST(l.order_ts AS TIMESTAMP) < CAST(p.starts_at_local AS TIMESTAMP) THEN 'before window'
                    WHEN CAST(l.order_ts AS TIMESTAMP) >= CAST(p.ends_at_local AS TIMESTAMP) THEN 'after window'
                    ELSE 'inside window' END AS timing,
               count_if(pr.category = p.category) AS product_in_promo_category,
               count_if(pr.category <> p.category) AS product_outside_promo_category,
               count(*) AS lines
        FROM ol_latest l
        LEFT JOIN promotions p ON l.promo_code = p.promo_code
        LEFT JOIN products pr ON l.product_id = pr.product_id
        WHERE l.promo_code IS NOT NULL
        GROUP BY 1 ORDER BY 1"""),
    ("D26", "Event order_ids vs exported orders", """
        WITH eo AS (SELECT DISTINCT platform, order_id FROM events WHERE order_id IS NOT NULL),
             o AS (SELECT DISTINCT order_id FROM ol)
        SELECT eo.platform, count(*) AS event_order_ids,
               count_if(o.order_id IS NOT NULL) AS found_in_orders,
               count_if(o.order_id IS NULL) AS not_in_orders
        FROM eo LEFT JOIN o USING (order_id) GROUP BY 1 ORDER BY 1"""),
    ("D27", "Exported orders with no event carrying their order_id, by order month", """
        WITH eo AS (SELECT DISTINCT order_id FROM events WHERE order_id IS NOT NULL)
        SELECT date_format(order_ts, 'yyyy-MM') AS order_month, count(*) AS orders,
               count_if(eo.order_id IS NULL) AS no_event
        FROM (SELECT order_id, min(order_ts) AS order_ts FROM ol GROUP BY 1) o
        LEFT JOIN eo USING (order_id) GROUP BY 1 ORDER BY 1"""),

    # ---------------------------------------------------------------- promotions
    ("D28", "Promotion calendar: parse failures, duplicates, durations, bad windows", """
        SELECT count(*) AS rows, count_if(_corrupt IS NOT NULL) AS unparsed_lines,
               count(DISTINCT promo_code) AS distinct_codes,
               count_if(ends_at_local <= starts_at_local) AS ends_not_after_start,
               min((unix_timestamp(CAST(ends_at_local AS TIMESTAMP)) -
                    unix_timestamp(CAST(starts_at_local AS TIMESTAMP))) / 60) AS min_minutes,
               max((unix_timestamp(CAST(ends_at_local AS TIMESTAMP)) -
                    unix_timestamp(CAST(starts_at_local AS TIMESTAMP))) / 60) AS max_minutes,
               min(discount_pct) AS min_pct, max(discount_pct) AS max_pct,
               min(starts_at_local) AS first_start, max(ends_at_local) AS last_end
        FROM promotions"""),
    ("D29", "Promotion calendar: rows that are not a two-hour window, or failed to parse", """
        SELECT promo_code, promo_name, category, hero_product_id, discount_pct,
               starts_at_local, ends_at_local, _corrupt
        FROM promotions
        WHERE _corrupt IS NOT NULL OR ends_at_local IS NULL OR starts_at_local IS NULL
           OR unix_timestamp(CAST(ends_at_local AS TIMESTAMP))
              - unix_timestamp(CAST(starts_at_local AS TIMESTAMP)) <> 7200
        ORDER BY starts_at_local"""),
    ("D30", "Promotion calendar: overlapping windows, unknown hero products or categories", """
        SELECT 'overlapping pairs' AS item, count(*) AS n
        FROM promotions a JOIN promotions b
          ON a.promo_code < b.promo_code AND a.starts_at_local < b.ends_at_local
         AND b.starts_at_local < a.ends_at_local
        UNION ALL
        SELECT 'hero product not in catalogue', count(*)
        FROM promotions p LEFT ANTI JOIN products pr ON p.hero_product_id = pr.product_id
        UNION ALL
        SELECT 'category not in catalogue', count(*)
        FROM promotions p LEFT ANTI JOIN (SELECT DISTINCT category FROM products) c USING (category)
        UNION ALL
        SELECT 'hero product in another category', count(*)
        FROM promotions p JOIN products pr ON p.hero_product_id = pr.product_id
        WHERE pr.category <> p.category"""),

    # ---------------------------------------------------------------- corrections
    ("D31", "Finance corrections: parse failures and reasons", """
        SELECT reason, count(*) AS rows, count_if(_corrupt IS NOT NULL) AS unparsed_lines,
               min(raised_on) AS first_raised, max(raised_on) AS last_raised
        FROM corrections GROUP BY 1 ORDER BY 2 DESC"""),
    ("D32", "Finance corrections: unparsed lines in full", """
        SELECT _corrupt FROM corrections WHERE _corrupt IS NOT NULL"""),
    ("D33", "Finance corrections vs order lines: does each correction find exactly one line?", """
        WITH lines AS (SELECT order_id, line_no, count(*) AS copies FROM ol GROUP BY 1, 2),
             orders AS (SELECT DISTINCT order_id FROM ol)
        SELECT c.reason, count(*) AS rows,
               count_if(l.order_id IS NOT NULL) AS line_found,
               count_if(l.order_id IS NULL AND o.order_id IS NOT NULL) AS order_found_line_missing,
               count_if(o.order_id IS NULL) AS order_not_found,
               count_if(l.copies > 1) AS line_in_several_exports
        FROM corrections c
        LEFT JOIN lines l ON c.order_id = l.order_id AND c.line_no = l.line_no
        LEFT JOIN orders o ON c.order_id = o.order_id
        WHERE c._corrupt IS NULL
        GROUP BY 1 ORDER BY 2 DESC"""),
    ("D34", "Finance corrections listed more than once for the same line", """
        SELECT count(*) AS repeated_lines,
               count_if(n_values = 1) AS same_value_repeated,
               count_if(n_values > 1) AS conflicting_values, max(n) AS max_rows
        FROM (SELECT order_id, line_no, count(*) AS n,
                     count(DISTINCT correct_discount_ghs) AS n_values
              FROM corrections WHERE _corrupt IS NULL GROUP BY 1, 2 HAVING count(*) > 1)"""),
    ("D35", "Finance corrections vs the line they correct (latest copy): no-ops and impossible values", """
        SELECT c.reason, count(*) AS matched,
               count_if(c.correct_discount_ghs = l.discount_ghs) AS same_as_current,
               count_if(c.correct_discount_ghs < 0) AS negative,
               count_if(c.correct_discount_ghs > l.unit_price_ghs * l.quantity) AS over_gross,
               count_if(c.raised_on < to_date(l.order_ts)) AS raised_before_order,
               round(sum(c.correct_discount_ghs - l.discount_ghs), 2) AS discount_change_ghs
        FROM corrections c JOIN ol_latest l ON c.order_id = l.order_id AND c.line_no = l.line_no
        WHERE c._corrupt IS NULL
        GROUP BY 1 ORDER BY 2 DESC"""),

    # ---------------------------------------------------------------- follow-ups to the first run
    ("D36", "Platform switch-over: events and orders per day, 5 to 20 July 2025", """
        WITH d AS (SELECT explode(sequence(DATE '2025-07-05', DATE '2025-07-20')) AS day),
             e AS (SELECT to_date(event_ts_utc) AS day, count_if(platform = 'v1') AS v1_events,
                          count_if(platform = 'v2') AS v2_events
                   FROM events GROUP BY 1),
             o AS (SELECT to_date(order_ts) AS day, count(DISTINCT order_id) AS orders
                   FROM ol GROUP BY 1)
        SELECT d.day, coalesce(e.v1_events, 0) AS v1_events, coalesce(e.v2_events, 0) AS v2_events,
               coalesce(o.orders, 0) AS orders
        FROM d LEFT JOIN e USING (day) LEFT JOIN o USING (day) ORDER BY d.day"""),
    ("D37", "Customer ids of 0 or missing, by platform and event type", """
        SELECT platform, event_type, count_if(customer_id IS NULL) AS customer_null,
               count_if(customer_id = 0) AS customer_zero, count(*) AS rows
        FROM events GROUP BY 1, 2 ORDER BY 1, 2"""),
    ("D38", "Order lines priced at zero: by product, status and promo", """
        SELECT l.product_id, p.product_name, p.category, p.list_price_ghs, l.status,
               l.promo_code IS NOT NULL AS has_promo, count(*) AS lines,
               min(l.order_ts) AS first_order, max(l.order_ts) AS last_order
        FROM ol_latest l LEFT JOIN products p USING (product_id)
        WHERE l.unit_price_ghs = 0
        GROUP BY 1, 2, 3, 4, 5, 6 ORDER BY 7 DESC"""),
    ("D39", "Promo lines ordered after their window: minutes after the end", """
        SELECT CASE WHEN mins < 15 THEN 'a: under 15 min' WHEN mins < 60 THEN 'b: 15-59 min'
                    WHEN mins < 24 * 60 THEN 'c: 1-24 h' ELSE 'd: over a day' END AS after_end,
               count(*) AS lines, min(mins) AS min_minutes, max(mins) AS max_minutes
        FROM (SELECT (unix_timestamp(CAST(l.order_ts AS TIMESTAMP))
                      - unix_timestamp(CAST(p.ends_at_local AS TIMESTAMP))) / 60 AS mins
              FROM ol_latest l JOIN promotions p USING (promo_code)
              WHERE CAST(l.order_ts AS TIMESTAMP) >= CAST(p.ends_at_local AS TIMESTAMP))
        GROUP BY 1 ORDER BY 1"""),
    ("D40", "Promo codes on order lines that are not in the calendar", """
        SELECT l.promo_code, count(*) AS lines, min(l.order_ts) AS first_order,
               max(l.order_ts) AS last_order, round(sum(l.discount_ghs), 2) AS discount_ghs
        FROM ol_latest l LEFT ANTI JOIN promotions p USING (promo_code)
        WHERE l.promo_code IS NOT NULL
        GROUP BY 1 ORDER BY 2 DESC"""),
    ("D41", "Promo lines inside a window but outside its category: which promotions", """
        SELECT p.promo_code, p.category AS promo_category, pr.category AS product_category,
               count(*) AS lines
        FROM ol_latest l JOIN promotions p USING (promo_code)
        JOIN products pr ON l.product_id = pr.product_id
        WHERE pr.category <> p.category
        GROUP BY 1, 2, 3 ORDER BY 4 DESC LIMIT 30"""),
    ("D42", "Promo lines with zero discount, by order month and channel; and how many Finance corrects", """
        SELECT date_format(l.order_ts, 'yyyy-MM') AS order_month, l.channel,
               count(*) AS promo_zero_discount_lines,
               count_if(c.order_id IS NOT NULL) AS in_finance_list
        FROM ol_latest l
        LEFT JOIN (SELECT DISTINCT order_id, line_no FROM corrections WHERE _corrupt IS NULL) c
          ON l.order_id = c.order_id AND l.line_no = c.line_no
        WHERE l.promo_code IS NOT NULL AND l.discount_ghs = 0
        GROUP BY 1, 2 ORDER BY 1, 2"""),
    ("D43", "Lines exported in the month after their order month: do they appear again later?", """
        WITH x AS (SELECT order_id, line_no, export_date, order_ts FROM ol
                   WHERE date_format(order_ts, 'yyyy-MM')
                         <> date_format(add_months(export_date, -1), 'yyyy-MM'))
        SELECT x.export_date, count(*) AS lines_outside_export_month,
               count_if(n.copies > 1) AS also_in_another_export,
               min(x.order_ts) AS first_order_ts, max(x.order_ts) AS last_order_ts
        FROM x JOIN (SELECT order_id, line_no, count(*) AS copies FROM ol GROUP BY 1, 2) n
          USING (order_id, line_no)
        GROUP BY 1 ORDER BY 1"""),
    ("D44", "Finance corrections that are awkward: unknown orders and repeated lines, in full", """
        SELECT c.order_id, c.line_no, c.correct_discount_ghs, c.reason, c.raised_on,
               CASE WHEN o.order_id IS NULL THEN 'order not in any export'
                    ELSE 'listed more than once' END AS problem
        FROM corrections c
        LEFT JOIN (SELECT DISTINCT order_id FROM ol) o USING (order_id)
        LEFT JOIN (SELECT order_id, line_no FROM corrections GROUP BY 1, 2 HAVING count(*) > 1) r
          ON c.order_id = r.order_id AND c.line_no = r.line_no
        WHERE c._corrupt IS NULL AND (o.order_id IS NULL OR r.order_id IS NOT NULL)
        ORDER BY 6, 1, 2"""),
    ("D45", "Purchase events per order vs order lines per order", """
        WITH pe AS (SELECT order_id, count(*) AS purchase_events FROM events
                    WHERE event_type = 'purchase' GROUP BY 1),
             ln AS (SELECT order_id, count(*) AS lines FROM ol_latest GROUP BY 1)
        SELECT coalesce(pe.purchase_events, 0) = ln.lines AS events_equal_lines,
               coalesce(pe.purchase_events, 0) AS purchase_events, ln.lines, count(*) AS orders
        FROM ln LEFT JOIN pe USING (order_id)
        GROUP BY 1, 2, 3 ORDER BY 4 DESC LIMIT 20"""),
    ("D46", "Orders whose lines disagree on customer, order time, channel or city", """
        SELECT count(*) AS orders_checked,
               count_if(customers > 1) AS several_customers, count_if(times > 1) AS several_times,
               count_if(channels > 1) AS several_channels, count_if(cities > 1) AS several_cities
        FROM (SELECT order_id, count(DISTINCT customer_id) AS customers,
                     count(DISTINCT order_ts) AS times, count(DISTINCT channel) AS channels,
                     count(DISTINCT city) AS cities
              FROM ol_latest GROUP BY 1)"""),
    ("D47", "Zero-priced lines and zero-discount promo lines, by promo code", """
        SELECT coalesce(promo_code, '(none)') AS promo_code,
               count_if(unit_price_ghs = 0) AS zero_price_lines,
               count_if(promo_code IS NOT NULL AND discount_ghs = 0) AS promo_zero_discount_lines,
               count(*) AS lines
        FROM ol_latest
        WHERE unit_price_ghs = 0 OR (promo_code IS NOT NULL AND discount_ghs = 0)
        GROUP BY 1 ORDER BY 3 DESC, 2 DESC"""),
    ("D48", "Calendar promo lines with zero discount (FREEGIFT excluded): promo, channel, Finance coverage", """
        SELECT l.promo_code, l.channel, count(*) AS zero_discount_lines,
               count_if(c.order_id IS NOT NULL) AS in_finance_list,
               min(l.order_ts) AS first_order, max(l.order_ts) AS last_order
        FROM ol_latest l
        JOIN promotions p USING (promo_code)
        LEFT JOIN (SELECT DISTINCT order_id, line_no FROM corrections WHERE _corrupt IS NULL) c
          ON l.order_id = c.order_id AND l.line_no = c.line_no
        WHERE l.discount_ghs = 0
        GROUP BY 1, 2 ORDER BY 3 DESC"""),
    ("D49", "Order time minus its purchase event time (minutes), by platform: is order_ts on another clock?", """
        WITH pe AS (SELECT order_id, platform, min(event_ts_utc) AS purchase_ts
                    FROM events WHERE event_type = 'purchase' AND order_id IS NOT NULL
                    GROUP BY 1, 2),
             o AS (SELECT order_id, min(CAST(order_ts AS TIMESTAMP)) AS order_ts FROM ol GROUP BY 1)
        SELECT pe.platform,
               round((unix_timestamp(o.order_ts) - unix_timestamp(pe.purchase_ts)) / 60) AS minutes,
               count(*) AS orders
        FROM pe JOIN o USING (order_id)
        GROUP BY 1, 2 ORDER BY 1, 3 DESC LIMIT 40"""),
    ("D50", "Which orders are stamped an hour after their purchase event: by channel, city and month", """
        WITH pe AS (SELECT order_id, min(event_ts_utc) AS purchase_ts
                    FROM events WHERE event_type = 'purchase' AND order_id IS NOT NULL GROUP BY 1),
             o AS (SELECT order_id, min(CAST(order_ts AS TIMESTAMP)) AS order_ts,
                          min(channel) AS channel, min(city) AS city FROM ol GROUP BY 1),
             j AS (SELECT o.*, (unix_timestamp(o.order_ts) - unix_timestamp(pe.purchase_ts)) / 60
                               >= 30 AS hour_late
                   FROM o JOIN pe USING (order_id))
        SELECT 'channel' AS by, channel AS value, count_if(hour_late) AS hour_late,
               count(*) AS orders, round(100 * count_if(hour_late) / count(*), 1) AS pct
        FROM j GROUP BY 1, 2
        UNION ALL
        SELECT 'city', city, count_if(hour_late), count(*),
               round(100 * count_if(hour_late) / count(*), 1) FROM j GROUP BY 1, 2
        UNION ALL
        SELECT 'order month', date_format(order_ts, 'yyyy-MM'), count_if(hour_late), count(*),
               round(100 * count_if(hour_late) / count(*), 1) FROM j GROUP BY 1, 2
        ORDER BY 1, 2"""),
    ("D51", "App orders stamped an hour late: exact first and last, and on-time app orders inside that span", """
        WITH pe AS (SELECT order_id, min(event_ts_utc) AS purchase_ts
                    FROM events WHERE event_type = 'purchase' AND order_id IS NOT NULL GROUP BY 1),
             j AS (SELECT o.order_id, o.channel, o.order_ts, pe.purchase_ts,
                          (unix_timestamp(o.order_ts) - unix_timestamp(pe.purchase_ts)) / 60 >= 30
                              AS hour_late
                   FROM (SELECT order_id, min(CAST(order_ts AS TIMESTAMP)) AS order_ts,
                                min(channel) AS channel FROM ol GROUP BY 1) o
                   JOIN pe USING (order_id)),
             span AS (SELECT min(purchase_ts) AS first_late, max(purchase_ts) AS last_late
                      FROM j WHERE hour_late)
        SELECT span.first_late AS first_late_purchase_utc, span.last_late AS last_late_purchase_utc,
               count_if(j.hour_late) AS late_app_orders,
               count_if(NOT j.hour_late AND j.channel = 'app'
                        AND j.purchase_ts BETWEEN span.first_late AND span.last_late)
                   AS on_time_app_orders_inside_span,
               count_if(j.hour_late AND j.channel <> 'app') AS late_non_app_orders
        FROM j CROSS JOIN span GROUP BY 1, 2"""),
    ("D52", "Share of lines marked pending, by days from order date to export date (regular exports)", """
        SELECT CASE WHEN d <= 10 THEN lpad(CAST(d AS STRING), 2, '0') ELSE '11+' END AS days_before_export,
               count(*) AS lines, count_if(status = 'pending') AS pending,
               round(100 * count_if(status = 'pending') / count(*), 1) AS pct_pending
        FROM (SELECT status, datediff(export_date, to_date(order_ts)) AS d FROM ol
              WHERE export_date <> DATE '2026-01-05')
        GROUP BY 1 ORDER BY 1"""),
    ("D53", "Customers buying in bulk (any line with quantity 20+): who, and their share of revenue", """
        WITH l AS (SELECT CAST(regexp_replace(customer_id, '^C0*', '') AS BIGINT) AS customer,
                          order_id, quantity, unit_price_ghs * quantity - discount_ghs AS net_ghs
                   FROM ol_latest),
             c AS (SELECT customer, count(DISTINCT order_id) AS orders, count(*) AS lines,
                          sum(quantity) AS units, max(quantity) AS max_qty,
                          sum(net_ghs) AS net_ghs
                   FROM l GROUP BY 1)
        SELECT customer, orders, lines, units, max_qty, round(net_ghs, 2) AS net_ghs,
               round(100 * net_ghs / (SELECT sum(net_ghs) FROM l), 2) AS pct_of_all_net_revenue,
               (SELECT count_if(quantity >= 20) FROM l) AS all_lines_qty_20_plus
        FROM c WHERE max_qty >= 20 ORDER BY units DESC LIMIT 10"""),
    ("D54", "Product skew: top products by share of events and of order lines", """
        WITH e AS (SELECT product_id, count(*) AS n FROM events WHERE product_id IS NOT NULL GROUP BY 1),
             o AS (SELECT product_id, count(*) AS n FROM ol_latest GROUP BY 1)
        SELECT 'events' AS source, e.product_id, p.product_name, p.category, e.n AS rows,
               round(100 * e.n / (SELECT sum(n) FROM e), 2) AS pct
        FROM (SELECT * FROM e ORDER BY n DESC LIMIT 5) e JOIN products p USING (product_id)
        UNION ALL
        SELECT 'order lines', o.product_id, p.product_name, p.category, o.n,
               round(100 * o.n / (SELECT sum(n) FROM o), 2)
        FROM (SELECT * FROM o ORDER BY n DESC LIMIT 5) o JOIN products p USING (product_id)
        ORDER BY 1, 6 DESC"""),
    ("D55", "Events and order lines dated before their product's launch date", """
        SELECT 'events' AS source, count(*) AS rows_before_launch, count(DISTINCT product_id) AS products
        FROM events e JOIN products p USING (product_id)
        WHERE to_date(e.event_ts_utc) < p.launched_on
        UNION ALL
        SELECT 'order lines', count(*), count(DISTINCT product_id)
        FROM ol_latest l JOIN products p USING (product_id)
        WHERE to_date(l.order_ts) < p.launched_on
        UNION ALL
        SELECT 'products launched inside the history', count(*), NULL
        FROM products WHERE launched_on >= DATE '2024-10-01'"""),
    ("D56", "Order lines and events before launch: by promo code, event type and days early", """
        SELECT 'order lines' AS source, coalesce(l.promo_code, '(none)') AS kind,
               min(datediff(p.launched_on, to_date(l.order_ts))) AS min_days_early,
               max(datediff(p.launched_on, to_date(l.order_ts))) AS max_days_early, count(*) AS rows
        FROM ol_latest l JOIN products p USING (product_id)
        WHERE to_date(l.order_ts) < p.launched_on GROUP BY 1, 2
        UNION ALL
        SELECT 'events', e.event_type,
               min(datediff(p.launched_on, to_date(e.event_ts_utc))),
               max(datediff(p.launched_on, to_date(e.event_ts_utc))), count(*)
        FROM events e JOIN products p USING (product_id)
        WHERE to_date(e.event_ts_utc) < p.launched_on GROUP BY 1, 2
        ORDER BY 1, 5 DESC"""),
    ("D57", "Are the after-window promo lines (D39) and the 1st-of-month lines in the previous export (D43) "
            "app orders from the clock-offset span (1 Mar 2025 - 30 Apr 2026, D51)?", """
        WITH span AS (SELECT l.*, l.channel = 'app'
                             AND CAST(l.order_ts AS TIMESTAMP) >= TIMESTAMP '2025-03-01 01:00:00'
                             AND CAST(l.order_ts AS TIMESTAMP) <  TIMESTAMP '2026-05-01 01:00:00'
                             AS in_offset_span
                      FROM ol_latest l)
        SELECT 'promo line after its window' AS what, count(*) AS lines,
               count_if(in_offset_span) AS app_in_offset_span
        FROM span s JOIN promotions p USING (promo_code)
        WHERE CAST(s.order_ts AS TIMESTAMP) >= CAST(p.ends_at_local AS TIMESTAMP)
        UNION ALL
        SELECT 'line in the export before its order month', count(*), count_if(in_offset_span)
        FROM span
        WHERE export_date <> DATE '2026-01-05'
          AND date_format(order_ts, 'yyyy-MM') <> date_format(add_months(export_date, -1), 'yyyy-MM')"""),
    ("D58", "Event dates of the repeated events (D04): which days were sent twice", """
        SELECT to_date(event_ts_utc) AS event_date, count(*) AS rows_in_resend_file
        FROM events WHERE source_file LIKE '%-resend.parquet'
        GROUP BY 1 ORDER BY 1"""),
]


def main() -> int:
    parser = argparse.ArgumentParser(description="Read-only diagnosis of a generated export folder.")
    parser.add_argument("root", type=Path, help="export folder, e.g. /home/jovyan/data/history")
    parser.add_argument("--only", help="comma-separated check ids to run, e.g. D49,D39")
    parser.add_argument("--reuse-staged", action="store_true",
                        help="read the staged copy from the last full run instead of the exports")
    args = parser.parse_args()
    wanted = set(args.only.split(",")) if args.only else None
    unknown = (wanted or set()) - {check_id for check_id, _, _ in CHECKS}
    if unknown:
        parser.error(f"unknown check ids: {sorted(unknown)}")

    spark = build_spark("diagnose")
    started = time.time()
    print(f"# Diagnosis of {args.root}" + (" (staged copy reused)" if args.reuse_staged else ""))
    print(f"# Spark {spark.version}, master {spark.sparkContext.master}, "
          f"started {time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime(started))}")
    register_views(spark, args.root, reuse_staged=args.reuse_staged)
    for check_id, question, sql in CHECKS:
        if wanted and check_id not in wanted:
            continue
        check_started = time.time()
        print(f"\n## {check_id}  {question}")
        spark.sql(sql).show(500, truncate=False)
        print(f"({check_id} took {time.time() - check_started:.1f} s)")
    ran = len(wanted) if wanted else len(CHECKS)
    print(f"\n# {'All ' if not wanted else ''}{ran} checks finished in {time.time() - started:.0f} s")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
