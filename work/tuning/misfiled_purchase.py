"""Purchase events of the order lines flagged misfiled_export, and the gap to order_ts."""
from pyspark.sql import functions as F

from kloudkart import tables
from kloudkart.session import build_spark

spark = build_spark("misfiled-purchase")
lines = spark.table(tables.ORDER_LINES).filter(
    (F.col("export_date") == "2026-06-02") & (F.col("order_ts") < "2026-05-01 00:01:00")
    & (F.col("channel") == "app"))
ev = spark.table(tables.EVENTS).filter(F.col("event_type") == "purchase").select(
    "order_id", "event_ts", "platform")
(lines.join(ev, "order_id").select(
    "export_date", "order_ts", "order_ts_corrected", "event_ts",
    ((F.col("order_ts").cast("long") - F.col("event_ts").cast("long")) / 60).alias("gap_min"))
 .show(truncate=False))
# Context: the latest app orders shifted in the April export, and the earliest unshifted in May's.
spark.sql(f"""
  SELECT export_date, min(order_ts) AS first_ts, max(order_ts) AS last_ts, count(*) AS lines,
         sum(CAST(clock_fix_applied AS INT)) AS shifted
  FROM {tables.ORDER_LINES}
  WHERE channel = 'app' AND order_ts >= '2026-04-30 22:00:00' AND order_ts < '2026-05-01 02:00:00'
  GROUP BY export_date ORDER BY export_date""").show(truncate=False)
spark.stop()
