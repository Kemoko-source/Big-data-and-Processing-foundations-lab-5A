"""Parquet compression codec vs file size, write time and Adwoa's query times.

    ./scripts/submit.sh tuning/compression_experiment.py > work/evidence/layout/compression.txt

For each codec (zstd, the table default; snappy; gzip; uncompressed), builds experiment
copies in lake.scratch, written the way the pipeline writes (hash distribution, sorted
within each task), with only 'write.parquet.compression-codec' changed
(iceberg.apache.org/docs/1.11.0/configuration/, "Write properties"):
  - events for one month (2026-03, the month in the runtime targets): written 3 times,
    write time reported as the median; then one query reading every row of the month;
  - order_lines, all two years by month: written 3 times; then the layout experiment's
    three queries (layout_experiment.QUERIES), 4 runs each, first run reported separately.
The codec actually used is read from one data file's Parquet footer, not assumed.
Experiments only: nothing reads lake.scratch, and the copies are dropped at the end.
"""
from __future__ import annotations

import os
import statistics
import sys
import time

import pyarrow.parquet as pq
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))  # layout_experiment, same folder
from layout_experiment import QUERIES, scan_metrics  # noqa: E402

from kloudkart import tables  # noqa: E402
from kloudkart.session import build_spark  # noqa: E402

CODECS = ["zstd", "snappy", "gzip", "uncompressed"]
WRITES = 3
QUERY_RUNS = 4
MONTH_START, MONTH_END = "2026-03-01 00:00:00", "2026-04-01 00:00:00"
EVENTS_QUERY = """
    SELECT date(event_ts) AS day, event_type, count(*) AS events,
           count(DISTINCT session_id) AS sessions
    FROM {t} GROUP BY 1, 2"""
SCAN_KEYS = ("total data file size (bytes)", "number of result data files")


def copy_of(spark, source, table, codec, partition_col, where=None):
    """Create an empty copy of source with the codec set, then write it WRITES times."""
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(f"CREATE TABLE {table} USING iceberg PARTITIONED BY (months({partition_col})) "
              f"TBLPROPERTIES ('write.parquet.compression-codec' = '{codec}') "
              f"AS SELECT * FROM {source} WHERE false")
    spark.sql(f"ALTER TABLE {table} WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY {partition_col}")
    rows = spark.table(source)
    if where is not None:
        rows = rows.filter(where)
    times = []
    for _ in range(WRITES):
        t0 = time.time()
        rows.writeTo(table).overwritePartitions()
        times.append(time.time() - t0)
    f = spark.table(f"{table}.files").agg(
        F.count("*").alias("files"), F.sum("file_size_in_bytes").alias("bytes"),
        F.sum("record_count").alias("rows"), F.first("file_path").alias("sample")).first()
    used = pq.ParquetFile(f.sample.removeprefix("file:")).metadata.row_group(0).column(0).compression
    print(f"# {table} codec {codec} (footer: {used}): {f.files} files, "
          f"{f.bytes / 2**20:,.1f} MiB, {f.rows:,} rows; write median "
          f"{statistics.median(times):.1f} s ({', '.join(f'{x:.1f}' for x in times)})")
    return f.rows


def time_query(spark, name, sql, table):
    times = []
    for _ in range(QUERY_RUNS):
        t0 = time.time()
        rows = spark.sql(sql.format(t=table)).collect()
        times.append(time.time() - t0)
    scan = {k: v for k, v in scan_metrics(spark).items() if k in SCAN_KEYS}
    print(f"#   {name} on {table}: first {times[0]:.2f} s, warm median "
          f"{statistics.median(times[1:]):.2f} s ({', '.join(f'{x:.2f}' for x in times[1:])}); "
          f"{len(rows)} result rows; scan: {scan}")
    return sorted(tuple(r) for r in rows)


def main() -> None:
    spark = build_spark("compression-experiment")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.scratch")
    month = (F.col("event_ts") >= F.lit(MONTH_START).cast("timestamp")) & \
            (F.col("event_ts") < F.lit(MONTH_END).cast("timestamp"))
    answers = {}
    row_counts = set()
    for codec in CODECS:
        ev, ol = f"lake.scratch.cx_events_{codec}", f"lake.scratch.cx_order_lines_{codec}"
        print(f"# == {codec}")
        n_ev = copy_of(spark, tables.EVENTS, ev, codec, "event_ts", month)
        n_ol = copy_of(spark, tables.ORDER_LINES, ol, codec, "order_ts_corrected")
        row_counts.add((n_ev, n_ol))
        answers.setdefault("events month", []).append(
            time_query(spark, "events month by day and type", EVENTS_QUERY, ev))
        for name, sql in QUERIES.items():
            answers.setdefault(name, []).append(time_query(spark, name, sql, ol))
    print(f"# row counts per codec (events month, order_lines): {sorted(row_counts)} "
          f"({'same' if len(row_counts) == 1 else 'DIFFERENT'} for every codec)")
    for name, per_codec in answers.items():
        same = all(a == per_codec[0] for a in per_codec)
        print(f"# {name}: {'same answer' if same else 'DIFFERENT ANSWERS'} for every codec")
    for codec in CODECS:
        for t in (f"lake.scratch.cx_events_{codec}", f"lake.scratch.cx_order_lines_{codec}"):
            spark.sql(f"DROP TABLE IF EXISTS {t} PURGE")
    print("# experiment copies dropped")
    spark.stop()


if __name__ == "__main__":
    main()
