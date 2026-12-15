"""Lines in curated order_lines whose corrected month is not their export's main month."""
from pyspark.sql import Window
from pyspark.sql import functions as F

from kloudkart import tables
from kloudkart.session import build_spark

spark = build_spark("misfiled-check")
lines = spark.table(tables.ORDER_LINES)
per = lines.groupBy("export_date", F.trunc("order_ts_corrected", "month").alias("m")).count()
best = per.withColumn("r", F.row_number().over(
    Window.partitionBy("export_date").orderBy(F.col("count").desc(), "m"))).filter("r = 1")
(lines.join(best.select("export_date", F.col("m").alias("main")), "export_date")
      .filter(F.trunc("order_ts_corrected", "month") != F.col("main"))
      .select("export_date", "main", "order_ts", "order_ts_corrected", "channel",
              "clock_fix_applied", "status")
      .show(truncate=False))
spark.stop()
