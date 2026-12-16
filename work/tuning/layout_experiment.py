"""File layout vs the queries Adwoa runs: order_lines partitioned by month vs by day.

    ./scripts/submit.sh tuning/layout_experiment.py

Builds two experiment copies of lake.curated.order_lines (same rows, sorted by
order_ts_corrected) in lake.scratch: by months() and by days(). Experiments only; nothing
reads lake.scratch. For each copy: file count and sizes (from .files), then each query 4
times (first run reported separately, median of the other 3), with Iceberg's scan metrics
for the last run (files read and skipped, bytes) read from this application's own Spark UI
REST API (Spark 4.1.3 docs, /docs/4.1.3/monitoring.html#rest-api, ".../sql").
"""
from __future__ import annotations

import json
import statistics
import time
import urllib.request

from pyspark.sql import functions as F

from kloudkart import tables
from kloudkart.session import build_spark

LAYOUTS = {"lake.scratch.ol_month": "months(order_ts_corrected)",
           "lake.scratch.ol_day": "days(order_ts_corrected)"}
QUERIES = {
    "Q1 last 90 days by day and category": """
        SELECT date(order_ts_corrected) AS day, category, count(*) AS lines,
               sum(quantity * unit_price_ghs - discount_ghs) AS net
        FROM {t} WHERE order_ts_corrected >= TIMESTAMP '2026-07-03 00:00:00'
                   AND order_ts_corrected <  TIMESTAMP '2026-10-01 00:00:00'
        GROUP BY 1, 2""",
    "Q2 one day, one category": """
        SELECT count(*) AS lines, sum(quantity * unit_price_ghs - discount_ghs) AS net
        FROM {t} WHERE order_ts_corrected >= TIMESTAMP '2026-09-15 00:00:00'
                   AND order_ts_corrected <  TIMESTAMP '2026-09-16 00:00:00'
                   AND category = 'Fashion'""",
    "Q3 two years by month and category": """
        SELECT date_trunc('month', order_ts_corrected) AS month, category, count(*) AS lines,
               sum(quantity * unit_price_ghs - discount_ghs) AS net
        FROM {t} GROUP BY 1, 2""",
}


def scan_metrics(spark) -> dict:
    """Metrics of the scan node(s) of this application's latest SQL execution."""
    base = spark.sparkContext.uiWebUrl
    app = spark.sparkContext.applicationId
    with urllib.request.urlopen(f"{base}/api/v1/applications/{app}/sql?details=true&length=1000") as r:
        executions = json.load(r)
    latest = max(executions, key=lambda e: e["id"])
    found = {}
    for node in latest.get("nodes", []):
        if "Scan" in node["nodeName"]:
            for m in node.get("metrics", []):
                found[m["name"]] = m["value"]
    return found


def main() -> None:
    spark = build_spark("layout-experiment")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.scratch")
    categories = [r.category for r in spark.table(tables.ORDER_LINES).select("category")
                  .distinct().collect()]
    print(f"# categories in order_lines: {sorted(c for c in categories if c)}")
    for table, spec in LAYOUTS.items():
        started = time.time()
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        spark.sql(f"CREATE TABLE {table} USING iceberg PARTITIONED BY ({spec}) "
                  f"AS SELECT * FROM {tables.ORDER_LINES} ORDER BY order_ts_corrected")
        f = spark.table(f"{table}.files").agg(
            F.count("*").alias("files"), F.sum("file_size_in_bytes").alias("bytes"),
            F.percentile("file_size_in_bytes", 0.5).alias("median"),
            F.min("file_size_in_bytes").alias("smallest"), F.max("file_size_in_bytes").alias("largest"),
            F.sum("record_count").alias("rows")).first()
        codec = dict(spark.sql(f"SHOW TBLPROPERTIES {table}").collect()).get(
            "write.parquet.compression-codec", "(table default)")
        print(f"# layout {table} {spec}: built in {time.time() - started:,.1f} s; {f.files} files, "
              f"{f.bytes / 2**20:,.1f} MiB, median {f.median / 2**10:,.0f} KiB, smallest "
              f"{f.smallest / 2**10:,.0f} KiB, largest {f.largest / 2**10:,.0f} KiB; {f.rows:,} rows; "
              f"parquet codec {codec}")

    for name, sql in QUERIES.items():
        answers = {}
        for table in LAYOUTS:
            times = []
            for _ in range(4):
                t0 = time.time()
                rows = spark.sql(sql.format(t=table)).collect()
                times.append(time.time() - t0)
            answers[table] = sorted(tuple(r) for r in rows)
            m = scan_metrics(spark)
            keep = {k: v for k, v in m.items() if any(s in k.lower() for s in
                    ("data files", "file size", "planning", "manifests", "files read", "size of files"))}
            print(f"# {name} on {table}: first {times[0]:.2f} s, warm median "
                  f"{statistics.median(times[1:]):.2f} s ({', '.join(f'{x:.2f}' for x in times[1:])}); "
                  f"{len(rows)} result rows; scan: {keep}")
        same = len({json.dumps(a, default=str) for a in answers.values()}) == 1
        print(f"# {name}: {'same answer' if same else 'DIFFERENT ANSWERS'} on both layouts")
    spark.stop()


if __name__ == "__main__":
    main()
