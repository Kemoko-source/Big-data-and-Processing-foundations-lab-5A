"""Time the events stage layer by layer on one month, with the noop writer (no output kept).

Each layer adds one piece of events.run() on top of the previous one, so the difference
between two layers is the cost of that piece. Every layer runs RUNS times in the same
session; the first run of the session also warms the JVM. Medians are what we compare.

Usage (inside the spark container, via scripts/submit.sh):
  tuning/bench_events.py <YYYY-MM> [runs] [layer ...]
"""
from __future__ import annotations

import datetime as dt
import statistics
import sys
import time
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from kloudkart import events, tables
from kloudkart.session import build_spark
from kloudkart.sources import PRODUCTS_CONTRACT, read_contract

ROOT = Path("/home/jovyan/data/history")


def classify_onejoin(rows, products, type_map):
    """Candidate: one aggregate finds repeated ids AND their first copy; one broadcast left
    join marks later copies. Replaces anti-join + semi-join + window (rows read once less,
    no window shuffle). Same reason logic as events._classify after the copy flags."""
    content = [c for c in rows.columns if c not in ("arrival_date", "source_file")]
    rows = rows.withColumn("content_hash", F.xxhash64(*content))
    first = (rows.groupBy("platform", "event_id")
             .agg(F.count(F.lit(1)).alias("n"),
                  F.min(F.struct("arrival_date", "source_file", "content_hash")).alias("f"))
             .filter(F.col("n") > 1)
             .select("platform", "event_id", F.col("f.arrival_date").alias("f_arrival"),
                     F.col("f.source_file").alias("f_file"), F.col("f.content_hash").alias("f_hash")))
    rows = rows.join(F.broadcast(first), ["platform", "event_id"], "left")
    is_later = F.col("f_file").isNotNull() & ~((F.col("arrival_date") == F.col("f_arrival"))
                                               & (F.col("source_file") == F.col("f_file")))
    rows = (rows.withColumn("copy_no", F.when(is_later, 2).otherwise(1))
                .withColumn("differs", F.coalesce(F.col("content_hash") != F.col("f_hash"), F.lit(False)))
                .drop("f_arrival", "f_file", "f_hash"))
    return events._reasons(rows, products, type_map)


def build(spark: SparkSession, month: dt.date):
    clickstream = ROOT / "clickstream"
    files = events.select_files(clickstream, month)
    raw = events._side_by_side(spark, clickstream, files)
    start, end = events.month_bounds(month)
    period = F.coalesce(F.col("event_ts"), F.col("arrival_date").cast("timestamp"))
    rows = raw.filter((period >= F.lit(start)) & (period < F.lit(end)))
    products = read_contract(spark, ROOT / "reference", PRODUCTS_CONTRACT,
                             [str(ROOT / "reference" / "products.parquet")]) \
        .select("product_id", "category", "launched_on")
    type_map = spark.table(tables.EVENT_TYPE_MAP)
    content = [c for c in rows.columns if c not in ("arrival_date", "source_file")]
    return {
        "read_side_by_side": lambda: raw,
        "month_filter": lambda: rows,
        "content_hash": lambda: rows.withColumn("h", F.xxhash64(*content)),
        "repeated_ids": lambda: rows.groupBy("platform", "event_id").count()
                                    .filter(F.col("count") > 1),
        "classify": lambda: events._classify(rows, products, type_map),
        "classify_onejoin": lambda: classify_onejoin(rows, products, type_map),
        "join_type_map": lambda: rows.join(F.broadcast(type_map), ["platform", "event_type_raw"], "left"),
        "join_products": lambda: rows.join(F.broadcast(products), "product_id", "left"),
        "reasons_no_dupes": lambda: events._reasons(
            rows.withColumn("copy_no", F.lit(1)).withColumn("differs", F.lit(False)), products, type_map),
    }, (lambda: events._classify(rows, products, type_map))


def main() -> None:
    month = dt.date.fromisoformat(sys.argv[1] + "-01")
    runs = int(sys.argv[2]) if len(sys.argv) > 2 else 3
    spark = build_spark(f"bench-events-{sys.argv[1]}")   # same session as the pipeline
    layers, classified = build(spark, month)
    wanted = sys.argv[3:] or list(layers) + ["classify_persist"]
    print(f"# bench {sys.argv[1]}, {runs} runs per layer, Spark {spark.version}, "
          f"{spark.sparkContext.master}, app {spark.sparkContext.applicationId}")
    for name in wanted:
        times = []
        for _ in range(runs):
            t0 = time.perf_counter()
            if name == "classify_persist":
                df = classified().persist(StorageLevel.DISK_ONLY)
                df.count()
                df.unpersist(blocking=True)
            else:
                layers[name]().write.format("noop").mode("overwrite").save()
            times.append(time.perf_counter() - t0)
        print(f"# {name:<18} median {statistics.median(times):6.1f} s   runs "
              + " ".join(f"{t:.1f}" for t in times), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
