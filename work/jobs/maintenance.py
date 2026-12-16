"""maintenance.py: table maintenance for the Kloud Kart lake (Iceberg 1.11.0 procedures).

    ./scripts/submit.sh jobs/maintenance.py --report-only
    ./scripts/submit.sh jobs/maintenance.py                      # tag, compact, expire, list orphans
    ./scripts/submit.sh jobs/maintenance.py --delete-orphans     # ... and delete the orphans

Steps, per table, in this order (iceberg.apache.org/docs/1.11.0/spark-procedures/):
  1. tag   the snapshots listed in work/evidence/snapshot_tags.json (the ones evidence
           files cite). A tagged snapshot is never expired while the tag exists
           (iceberg.apache.org/docs/1.11.0/branching/), so time travel to it keeps working.
  2. compact  rewrite_data_files, binpack (the default strategy): only partitions with
           at least --min-input-files small files are rewritten.
  3. expire   expire_snapshots older than --expire-older-than-hours, keeping at least
           --retain-last snapshots and every tagged one; data files no remaining snapshot
           references are deleted.
  4. orphans  remove_orphan_files older than --orphans-older-than-hours (default 72, the
           procedure's own default of 3 days; the procedure refuses under 24): files in the table folder that no snapshot
           references, e.g. left by a write that was killed. Listed only (dry run) unless
           --delete-orphans. Never lower it while a pipeline run may be writing: a running
           job's new files are not referenced yet and would be deleted.
Before and after each table: snapshots, live data files and bytes, and files and bytes
referenced by any snapshot. Raw exports are never touched: every path is inside the lake.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from kloudkart import tables
from kloudkart.session import build_spark

TABLES = [tables.EVENTS, tables.ORDER_LINES, tables.QUARANTINE, tables.PROMOTION_WINDOWS,
          tables.PROMOTION_PERFORMANCE, tables.RUN_LOG, tables.EVENT_TYPE_MAP,
          tables.BULK_BUYERS, tables.DATA_GAPS]
TAGS_FILE = Path("/home/jovyan/work/evidence/snapshot_tags.json")
CATALOG = "lake"


def state(spark: SparkSession, table: str) -> dict:
    """Snapshots, live files, and files any snapshot still references (what expiry frees)."""
    live = spark.table(f"{table}.files").agg(F.count("*"), F.sum("file_size_in_bytes")).first()
    every = (spark.table(f"{table}.all_data_files").select("file_path", "file_size_in_bytes")
             .distinct().agg(F.count("*"), F.sum("file_size_in_bytes")).first())
    small = spark.table(f"{table}.files").filter(F.col("file_size_in_bytes") < 32 * 2**20).count()
    return {"snapshots": spark.table(f"{table}.snapshots").count(),
            "live_files": live[0], "live_mib": round((live[1] or 0) / 2**20, 1),
            "live_files_under_32mib": small,
            "all_files": every[0], "all_mib": round((every[1] or 0) / 2**20, 1)}


def show(label: str, table: str, s: dict) -> None:
    print(f"# {label:<6} {table}: {s['snapshots']} snapshots; live {s['live_files']} files "
          f"{s['live_mib']:,} MiB ({s['live_files_under_32mib']} under 32 MiB); referenced by any "
          f"snapshot {s['all_files']} files {s['all_mib']:,} MiB")


def compaction_scope(spark: SparkSession, table: str) -> str | None:
    """None = compact the whole table. For a table whose partitioning changed (tables.
    _PARTITION_CHANGES), only the dates already written in the new layout: rewrite_data_files
    otherwise rewrites every old-layout file into the new layout, i.e. rewrites the whole
    history (seen on 16 Dec: order_lines' 23 month files became 897 day files; rolled back,
    work/evidence/mid_lab/). "skip" when no file is in the new layout yet."""
    if table not in tables._PARTITION_CHANGES:
        return None
    new = tables._PARTITION_CHANGES[table][1]            # e.g. 'days(order_ts_corrected)'
    column = new[new.index("(") + 1:-1]
    field = f"{column}_{new[:new.index('(')].rstrip('s')}"   # days(x) -> partition field x_day
    # Files of the new layout are those whose new partition field is set (NULL in old files).
    # A month run rewrites a whole month, so a month holding a new-layout file holds only
    # new-layout files: the scope is exactly those months (a date range from the first one
    # would take in old-layout months in between, e.g. April to August after March and
    # September were rerun).
    months = [r.m for r in spark.sql(
        f"SELECT DISTINCT trunc(partition.{field}, 'MM') AS m FROM {table}.files "
        f"WHERE partition.{field} IS NOT NULL ORDER BY m").collect()]
    if not months:
        return "skip"
    def next_month(d):
        return d.replace(year=d.year + d.month // 12, month=d.month % 12 + 1)
    return " OR ".join(f"({column} >= '{m:%Y-%m-%d} 00:00:00' AND {column} < "
                       f"'{next_month(m):%Y-%m-%d} 00:00:00')" for m in months)

def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--report-only", action="store_true")
    parser.add_argument("--min-input-files", type=int, default=5,
                        help="compact a partition only if it has this many small files (default 5)")
    parser.add_argument("--expire-older-than-hours", type=float, default=24.0)
    parser.add_argument("--retain-last", type=int, default=5)
    parser.add_argument("--orphans-older-than-hours", type=float, default=72.0)
    parser.add_argument("--delete-orphans", action="store_true")
    args = parser.parse_args()
    if args.orphans_older_than_hours < 24:
        # The procedure itself refuses a window under 24 h (Iceberg 1.11.0: "Cannot remove
        # orphan files with an interval less than 24 hours"): files of a write still in
        # progress are not referenced yet and would look like orphans.
        parser.error("--orphans-older-than-hours must be at least 24 (Iceberg refuses less)")

    spark = build_spark("maintenance")
    started = time.time()
    now = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
    print(f"# maintenance {now:%Y-%m-%dT%H:%M:%SZ}: {vars(args)}")
    before = {t: state(spark, t) for t in TABLES}
    for t in TABLES:
        show("before", t, before[t])
    if args.report_only:
        spark.stop()
        return 0

    tags = json.loads(TAGS_FILE.read_text())["tags"] if TAGS_FILE.exists() else []
    for tag in tags:
        # Tag names are quoted: they contain dashes. Without RETAIN the tag never expires.
        spark.sql(f"ALTER TABLE {tag['table']} CREATE OR REPLACE TAG `{tag['tag']}` "
                  f"AS OF VERSION {int(tag['snapshot_id'])}")
        print(f"# tag    {tag['table']} {tag['tag']} -> {tag['snapshot_id']}")

    expire_before = now - dt.timedelta(hours=args.expire_older_than_hours)
    orphans_before = now - dt.timedelta(hours=args.orphans_older_than_hours)
    for t in TABLES:
        where = compaction_scope(spark, t)
        if where == "skip":
            print(f"# compact {t}: skipped (partitioning changed, no file in the new layout yet)")
        else:
            c = spark.sql(f"CALL {CATALOG}.system.rewrite_data_files(table => '{t}', "
                          f"options => map('min-input-files', '{args.min_input_files}')"
                          f"{f', where => {chr(34)}{where}{chr(34)}' if where else ''})").first()
            print(f"# compact {t}{f' where {where}' if where else ''}: "
                  f"{c.rewritten_data_files_count} files rewritten into "
                  f"{c.added_data_files_count} ({c.rewritten_bytes_count / 2**20:,.1f} MiB)")
        e = spark.sql(f"CALL {CATALOG}.system.expire_snapshots(table => '{t}', "
                      f"older_than => TIMESTAMP '{expire_before:%Y-%m-%d %H:%M:%S}', "
                      f"retain_last => {args.retain_last})").first()
        print(f"# expire  {t}: {e.deleted_data_files_count} data files, "
              f"{e.deleted_manifest_files_count} manifests, {e.deleted_manifest_lists_count} "
              f"manifest lists deleted")
        o = spark.sql(f"CALL {CATALOG}.system.remove_orphan_files(table => '{t}', "
                      f"older_than => TIMESTAMP '{orphans_before:%Y-%m-%d %H:%M:%S}', "
                      f"dry_run => {str(not args.delete_orphans).lower()})").collect()
        print(f"# orphans {t}: {len(o)} files older than {orphans_before:%Y-%m-%d %H:%M}Z "
              f"{'deleted' if args.delete_orphans else 'found (dry run, nothing deleted)'}")

    for t in TABLES:
        show("after", t, state(spark, t))
    for tag in tags:   # every tagged snapshot must still be readable after expiry
        # Spark 4 dropped the `tag` read option; VERSION AS OF takes a tag name
        # (iceberg.apache.org/docs/1.11.0/spark-queries/, "Time travel").
        n = spark.sql(f"SELECT count(*) FROM {tag['table']} VERSION AS OF '{tag['tag']}'").first()[0]
        print(f"# check  {tag['table']} tag {tag['tag']} readable: {n:,} rows")
    print(f"# maintenance done in {time.time() - started:,.1f} s")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
