"""Spark's event measures per used window (lake.curated.promotion_windows) as CSV, for
single_machine_windows.py to check against. Aggregates only: no customer data."""
import sys
from pyspark.sql import functions as F
from kloudkart import tables
from kloudkart.session import build_spark

spark = build_spark("export-spark-windows")
rows = (spark.table(tables.PROMOTION_WINDOWS).filter(F.col("dropped_reason").isNull())
        .select("promo_code", "window_kind", "weeks_before", "views", "cart_adds", "purchases")
        .orderBy("promo_code", "window_kind", "weeks_before").toPandas())
rows.to_csv(sys.argv[1], index=False)
print(f"# {len(rows)} used windows written to {sys.argv[1]}")
spark.stop()
