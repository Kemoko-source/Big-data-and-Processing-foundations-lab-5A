"""Snapshots per table by commit day (UTC), for choosing the expiry window."""
from pyspark.sql import functions as F
from kloudkart import tables
from kloudkart.session import build_spark

spark = build_spark("snapshot-ages")
for t in (tables.EVENTS, tables.ORDER_LINES, tables.QUARANTINE, tables.RUN_LOG):
    rows = (spark.table(f"{t}.snapshots").groupBy(F.to_date("committed_at").alias("day"))
            .agg(F.count("*").alias("n"), F.min("committed_at").alias("first"),
                 F.max("committed_at").alias("last")).orderBy("day").collect())
    print(f"# {t}: " + "; ".join(f"{r.day} {r.n} ({r.first:%H:%M}-{r.last:%H:%M})" for r in rows))
spark.stop()
