"""Clock rule check on curated order lines: shifted orders by gap to their first purchase event."""
from kloudkart import tables
from kloudkart.session import build_spark

spark = build_spark("clock-rule-check")
spark.sql(f"""
  WITH p AS (SELECT order_id, min(event_ts) AS purchase_ts FROM {tables.EVENTS}
             WHERE event_type = 'purchase' AND order_id IS NOT NULL GROUP BY order_id),
       o AS (SELECT DISTINCT order_id, channel, order_ts, clock_fix_applied FROM {tables.ORDER_LINES})
  SELECT clock_fix_applied, channel = 'app' AS app,
         CASE WHEN p.purchase_ts IS NULL THEN 'no purchase event'
              WHEN unix_timestamp(order_ts) - unix_timestamp(purchase_ts) BETWEEN 3540 AND 3720 THEN 'gap 59-62 min'
              WHEN unix_timestamp(order_ts) - unix_timestamp(purchase_ts) BETWEEN 0 AND 120 THEN 'gap 0-2 min'
              ELSE 'other gap' END AS gap,
         count(*) AS orders
  FROM o LEFT JOIN p USING (order_id) GROUP BY 1, 2, 3 ORDER BY 1, 2, 3""").show(truncate=False)
spark.stop()
