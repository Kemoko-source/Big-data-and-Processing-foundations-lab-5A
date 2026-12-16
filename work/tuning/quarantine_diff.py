"""Which columns differ between two snapshots' quarantine rows of one source and month.

Usage: quarantine_diff.py <source_table> <YYYY-MM> <snapshot_a> <snapshot_b>
Pairs rows by record_key and prints, per pair, the names of the columns that differ, and
for the payload the JSON keys that differ with both values of the `reason` key only (the
correction's business reason text; no customer data). Time travel: versionAsOf
(Spark 4.1.3 docs, /docs/4.1.3/sql-ref-syntax-qry-select-time-travel.html).
"""
import datetime as dt
import json
import sys

from pyspark.sql import functions as F

from kloudkart import tables
from kloudkart.events import month_bounds
from kloudkart.session import build_spark


def main() -> None:
    source, month_text, snap_a, snap_b = sys.argv[1:5]
    start, end = month_bounds(dt.date.fromisoformat(month_text + "-01"))
    spark = build_spark("quarantine-diff")

    def rows(snapshot: str) -> dict:
        df = (spark.read.option("versionAsOf", int(snapshot)).table(tables.QUARANTINE)
              .filter((F.col("source_table") == source) & (F.col("period_ts") >= F.lit(start))
                      & (F.col("period_ts") < F.lit(end)))
              .drop("run_id"))
        return {r.record_key: r.asDict() for r in df.collect()}

    a, b = rows(snap_a), rows(snap_b)
    print(f"# {source} {month_text}: {len(a)} rows in {snap_a}, {len(b)} rows in {snap_b}; "
          f"keys only in one: {sorted(set(a) ^ set(b))}")
    for key in sorted(set(a) & set(b)):
        differ = [c for c in a[key] if a[key][c] != b[key][c]]
        line = f"# {key}: columns differing {differ}"
        if "payload" in differ:
            pa, pb = json.loads(a[key]["payload"]), json.loads(b[key]["payload"])
            keys = sorted(k for k in set(pa) | set(pb) if pa.get(k) != pb.get(k))
            line += f"; payload keys differing {keys}; reason {pa.get('reason')!r} -> {pb.get('reason')!r}"
        print(line)
    spark.stop()


if __name__ == "__main__":
    main()
