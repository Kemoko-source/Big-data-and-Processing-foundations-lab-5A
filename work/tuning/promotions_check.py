"""Check the promotion table: comparison windows per promotion vs D59, and a readable extract."""
import re
import sys

from pyspark.sql import functions as F

from kloudkart import tables
from kloudkart.session import build_spark

spark = build_spark("promotions-check")
d59 = {}
for line in open("/home/jovyan/work/evidence/diagnosis/checks_history_D59_D63.txt"):
    m = re.match(r"\|(FS\w+|BLACKFRI\d+)\s*\|\S+ \S+\s*\|\d+\s*\|\d+\s*\|\d+\s*\|[\d.]+\s*\|[\d.]+\s*\|(\d+)", line)
    if m and m.group(1) not in d59:
        d59[m.group(1)] = int(m.group(2))
mine = {r.promo_code: r.comparison_windows for r in
        spark.table(tables.PROMOTION_PERFORMANCE).select("promo_code", "comparison_windows").collect()}
diff = {k: (d59.get(k), v) for k, v in mine.items() if d59.get(k) != v}
print(f"# D59 rows parsed: {len(d59)}; promotions: {len(mine)}; window-count differences: {diff}")
spark.table(tables.PROMOTION_PERFORMANCE).select(
    "promo_code", "category", F.round("revenue_ratio", 2).alias("ratio"),
    F.round("revenue_ratio_incl_bulk", 2).alias("ratio_incl_bulk"),
    F.round("orders_ratio", 2).alias("orders_r"), F.round("views_ratio", 2).alias("views_r"),
    "comparison_windows", "baseline_status", "provisional",
    F.round("bulk_buyer_share_pct", 1).alias("bulk_pct"),
    F.round("pct_pending_revenue", 1).alias("pend_pct")).orderBy("starts_at").show(80, truncate=False)
spark.table(tables.PROMOTION_PERFORMANCE).filter(F.col("note").isNotNull()) \
    .select("promo_code", "note").orderBy("starts_at").show(20, truncate=False)
spark.stop()
