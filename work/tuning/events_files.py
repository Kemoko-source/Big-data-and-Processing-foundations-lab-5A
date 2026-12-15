"""Data-file layout of the events table (current snapshot, or the snapshot id given): files, sizes."""
import sys

from kloudkart import tables
from kloudkart.session import build_spark

# Optional snapshot id: the layout as of that snapshot (Iceberg time travel on the files table).
spark = build_spark("events-files")
files = spark.read.option("versionAsOf", sys.argv[1]).table(f"{tables.EVENTS}.files") \
    if len(sys.argv) > 1 else spark.table(f"{tables.EVENTS}.files")
files.createOrReplaceTempView("events_files")
spark.sql("""
    SELECT count(*) AS files, round(sum(file_size_in_bytes) / 1048576) AS total_mib,
           round(min(file_size_in_bytes) / 1048576, 1) AS min_mib,
           round(percentile_approx(file_size_in_bytes, 0.5) / 1048576, 1) AS median_mib,
           round(max(file_size_in_bytes) / 1048576, 1) AS max_mib,
           count(DISTINCT partition) AS partitions
    FROM events_files""").show(truncate=False)
spark.stop()
