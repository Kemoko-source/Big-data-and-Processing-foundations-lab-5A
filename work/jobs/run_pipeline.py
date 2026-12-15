"""run_pipeline.py: the single driver for the Kloud Kart curated history.

    ./scripts/submit.sh jobs/run_pipeline.py --full
    ./scripts/submit.sh jobs/run_pipeline.py --month 2026-03
    ./scripts/submit.sh jobs/run_pipeline.py --month 2026-03 --stages events

Runs the stages in order. Each stage writes its tables with one atomic Iceberg commit
per table and appends a 'started' and a 'succeeded' (or 'failed') row to lake.ops.run_log.
A failed stage stops the run with a non-zero exit code; re-running the same command
replaces what the failed run may have written, so a re-run is the recovery.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import time
import traceback
from pathlib import Path

from kloudkart import corrections, events, orders, promotions, runlog, tables
from kloudkart.session import build_spark

# Stages in run order. order_lines reads curated events (purchase times for the clock fix),
# so it runs after events; corrections MERGE into order_lines, so they run after it; the
# promotion tables read all three, so they run last.
STAGES = {
    "events": events.run,
    "order_lines": orders.run,
    "corrections": corrections.run,
    "promotions": promotions.run,
}


def parse_month(text: str) -> dt.date:
    """YYYY-MM inside the history (Oct 2024 to Sep 2026) -> first day of that month."""
    month = dt.datetime.strptime(text, "%Y-%m").date()
    if not dt.date(2024, 10, 1) <= month <= dt.date(2026, 9, 1):
        raise argparse.ArgumentTypeError(f"{text} is outside the history (2024-10 to 2026-09)")
    return month


def main() -> int:
    parser = argparse.ArgumentParser(description="Build the curated Kloud Kart history.")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--full", action="store_true", help="rebuild the whole history")
    mode.add_argument("--month", type=parse_month, help="reprocess one month, e.g. 2026-03")
    parser.add_argument("--data", type=Path, default=Path("/home/jovyan/data/history"),
                        help="export folder (default: the full history)")
    parser.add_argument("--stages", default=",".join(STAGES),
                        help=f"comma-separated stages to run, in order (default: {','.join(STAGES)})")
    args = parser.parse_args()
    stages = args.stages.split(",")
    unknown = [s for s in stages if s not in STAGES]
    if unknown:
        parser.error(f"unknown stages {unknown}; known: {list(STAGES)}")

    mode_name = "full" if args.full else "month"
    month_text = f"{args.month:%Y-%m}" if args.month else None
    run_id = runlog.new_run_id()
    spark = build_spark(f"kloudkart-{mode_name}" + (f"-{month_text}" if month_text else ""))
    print(f"# run {run_id}: {mode_name}{' ' + month_text if month_text else ''}, "
          f"data {args.data}, stages {stages}, Spark {spark.version}, {spark.sparkContext.master}, "
          f"app {spark.sparkContext.applicationId}", flush=True)
    created = tables.ensure_tables(spark)
    if created:
        print(f"# created tables: {created}", flush=True)

    run_started = time.time()
    for stage in stages:
        runlog.log(spark, run_id, stage, mode_name, month_text, "started")
        stage_started = time.time()
        try:
            result = STAGES[stage](spark, args.data, args.month, run_id)
        except Exception as error:   # logged, then re-raised: the run must fail visibly
            runlog.log(spark, run_id, stage, mode_name, month_text, "failed",
                       seconds=round(time.time() - stage_started, 1),
                       message=f"{type(error).__name__}: {error}"[:2000])
            traceback.print_exc()
            print(f"# run {run_id} FAILED in stage {stage}", flush=True)
            spark.stop()
            return 1
        runlog.log(spark, run_id, stage, mode_name, month_text, "succeeded",
                   seconds=result["seconds"], rows_in_scope=result["rows_in_scope"],
                   rows_curated=result["rows_curated"], rows_quarantined=result["rows_quarantined"],
                   detail=result["detail"])
        print(f"# stage {stage}: {result['rows_in_scope']:,} rows in scope = "
              f"{result['rows_curated']:,} curated + {result['rows_quarantined']:,} quarantined, "
              f"{result['seconds']} s", flush=True)
        print(f"#   {json.dumps(result['detail'], sort_keys=True)}", flush=True)

    print(f"# run {run_id} succeeded in {time.time() - run_started:.1f} s", flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
