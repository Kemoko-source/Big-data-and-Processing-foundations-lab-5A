"""(--apply: first run tables.ensure_tables.) Print the events table's properties and sort order (layout evidence for the tuning log)."""
from kloudkart import tables
from kloudkart.session import build_spark

spark = build_spark("show-events-props")
import sys
if "--apply" in sys.argv:
    tables.ensure_tables(spark)
for r in spark.sql(f"SHOW TBLPROPERTIES {tables.EVENTS}").collect():
    print(f"# {r.key} = {r.value}")
spark.stop()
