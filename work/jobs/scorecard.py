"""scorecard.py: the promotion scorecard, Nana's budget question in one row per promotion.

    ./scripts/submit.sh jobs/scorecard.py

Run after the pipeline (it reads lake.curated.promotion_performance, promotion_windows and
order_lines; it writes nothing they read). Writes:
  - lake.curated.promotion_scorecard, rewritten whole (74 rows): for each promotion, the
    extra net revenue against its normal comparison weeks, the discount given, a verdict
    and a confidence label in plain words;
  - work/evidence/scorecard/promotion_scorecard.md, the same as a readable page.

Definitions are the pipeline's (promotions.py): net revenue = quantity x unit price -
discount (Finance-corrected), cancelled lines left out, the bulk buyer left out (the
headline measure); the baseline is the median of the comparison weeks. Discount given =
the discount on the same lines in the promotion window. Revenue, not profit: product costs
are not in the data.

Check: the scorecard recomputes each promotion window's net revenue from order_lines and
stops if it differs from promotion_performance by more than GHS 0.01.
"""
from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql import functions as F

from kloudkart import tables
from kloudkart.promotions import COMPARISON_WEEKS, PENDING_LIMIT_PCT, WEAK_WINDOWS, _match
from kloudkart.session import build_spark

SCORECARD = "lake.curated.promotion_scorecard"
# The confidence label says "over half" (plain words for Nana); it must follow the threshold.
assert PENDING_LIMIT_PCT == 50.0, "PENDING_LIMIT_PCT changed: update the 'over half' wording"
REPORT = Path("/home/jovyan/work/evidence/scorecard/promotion_scorecard.md")


def build(spark):
    perf = spark.table(tables.PROMOTION_PERFORMANCE)
    own = (spark.table(tables.PROMOTION_WINDOWS)
           .filter((F.col("window_kind") == "promotion") & F.col("dropped_reason").isNull())
           .select("promo_code", "window_kind", "weeks_before", "window_start", "window_end",
                   "category"))
    lines = (spark.table(tables.ORDER_LINES)
             .filter((F.col("status") != "cancelled") & ~F.col("is_bulk_buyer"))
             .select("category", "order_ts_corrected", "discount_ghs",
                     (F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")).alias("net")))
    in_window = (_match(lines, own, "order_ts_corrected").groupBy("promo_code").agg(
        F.sum("discount_ghs").cast("decimal(18,2)").alias("discount_given_ghs"),
        F.sum("net").cast("decimal(18,2)").alias("check_net_ghs")))

    extra = F.col("net_revenue_excl_bulk_ghs") - F.col("baseline_net_revenue_excl_bulk_ghs")
    no_baseline = F.col("baseline_status") == "no baseline"
    verdict = (F.when(no_baseline | extra.isNull(), "cannot tell: no normal weeks to compare with")
                .when(extra > 0, "earned more than a normal week, after discounts")
                .otherwise("earned less than a normal week, after discounts"))
    confidence = (F.when(no_baseline, "none")
                   .when(F.col("provisional"), "may change: over half its revenue was still pending when exported")
                   .when(F.col("baseline_status") == "weak", f"weak: only {WEAK_WINDOWS} normal weeks to compare with")
                   .otherwise("firm"))
    return (perf.join(in_window, "promo_code", "left")
                .select("promo_code", "promo_name",
                        F.coalesce("category", F.lit("all categories")).alias("category"),
                        "discount_pct", "starts_at", "ends_at",
                        F.col("net_revenue_excl_bulk_ghs").alias("net_revenue_ghs"),
                        F.col("baseline_net_revenue_excl_bulk_ghs").alias("normal_week_net_revenue_ghs"),
                        extra.cast("decimal(18,2)").alias("extra_net_revenue_ghs"),
                        # 0 only for a measured window with no eligible lines; unknown stays NULL.
                        F.when(F.col("net_revenue_excl_bulk_ghs").isNotNull(),
                               F.coalesce("discount_given_ghs", F.lit(0).cast("decimal(18,2)")))
                         .alias("discount_given_ghs"),
                        verdict.alias("verdict"), confidence.alias("confidence"),
                        F.col("note"),
                        F.col("run_id").alias("pipeline_run_id"),
                        F.col("check_net_ghs"))
                .orderBy("starts_at"))


def check(rows) -> None:
    # An unmeasured window (net NULL) must have no lines either; a measured one must match.
    bad = [r.promo_code for r in rows
           if ((r.check_net_ghs or 0) != 0 if r.net_revenue_ghs is None
               else abs((r.check_net_ghs or 0) - r.net_revenue_ghs) > 0.01)]
    if bad:
        sys.exit(f"scorecard net revenue differs from promotion_performance for {bad}; not written")


def money(v) -> str:
    return "" if v is None else f"{v:,.0f}"


def write_report(rows) -> None:
    firm = [r for r in rows if r.confidence == "firm"]
    run_ids = sorted({r.pipeline_run_id for r in rows})
    lines = [
        "# Promotion scorecard",
        "",
        f"Built from pipeline run {', '.join(run_ids)} (compare with the latest succeeded run "
        "in the run log; if it is newer, re-run the scorecard).",
        "",
        "One row per promotion. Net revenue is after discounts and Finance's corrections, with "
        "cancelled orders and the one bulk buyer left out. A normal week is the median of the "
        f"same hours in up to {COMPARISON_WEEKS} earlier weeks. Revenue, not profit: product costs are not in "
        "the data. Amounts in GHS.",
        "",
        f"- Promotions: {len(rows)}; earned more than a normal week: "
        f"{sum(r.verdict.startswith('earned more') for r in rows)}; earned less: "
        f"{sum(r.verdict.startswith('earned less') for r in rows)}; cannot tell: "
        f"{sum(r.verdict.startswith('cannot') for r in rows)}.",
        f"- Firm results only ({len(firm)}): more {sum(r.verdict.startswith('earned more') for r in firm)}, "
        f"less {sum(r.verdict.startswith('earned less') for r in firm)}.",
        "",
        "| Promotion | Category | Discount | Starts | Net revenue | Normal week | Extra | Discount given | Verdict | Confidence |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in rows:
        lines.append(f"| {r.promo_code} {r.promo_name} | {r.category} | {r.discount_pct}% | "
                     f"{r.starts_at:%Y-%m-%d %H:%M} | {money(r.net_revenue_ghs)} | "
                     f"{money(r.normal_week_net_revenue_ghs)} | {money(r.extra_net_revenue_ghs)} | "
                     f"{money(r.discount_given_ghs)} | {r.verdict} | {r.confidence} |")
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> None:
    spark = build_spark("scorecard")
    scorecard = build(spark).cache()
    rows = scorecard.collect()
    check(rows)
    scorecard.drop("check_net_ghs").writeTo(SCORECARD).using("iceberg").createOrReplace()
    write_report(rows)
    written = spark.table(SCORECARD).count()
    print(f"# {SCORECARD}: {written} rows, snapshot {tables.current_snapshot_id(spark, SCORECARD)}, "
          f"from pipeline run {sorted({r.pipeline_run_id for r in rows})}; report {REPORT}")
    for verdict, n in sorted({r.verdict: sum(x.verdict == r.verdict for x in rows) for r in rows}.items()):
        print(f"#   {n:3d}  {verdict}")
    spark.stop()


if __name__ == "__main__":
    main()
