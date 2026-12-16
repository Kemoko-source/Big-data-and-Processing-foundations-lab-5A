# Improvement beyond the brief: the promotion scorecard

## The problem it solves

<your bullets: Nana's question is a yes/no per promotion (did it pay for itself?), but
`promotion_performance` answers it in ratios, medians and status codes she would need
Adwoa to translate; what goes wrong if she reads the ratios herself (e.g. a ratio of 10
with "no baseline" or "provisional" beside it)>

## What I built

- `work/jobs/scorecard.py`, run after the pipeline:
  `./scripts/submit.sh jobs/scorecard.py` (about 30 s).
- It writes `lake.curated.promotion_scorecard`, one row per promotion (74), rewritten whole
  on each run, with:
  - net revenue in the promotion window and in a normal week (the median of the same hours
    in up to 4 earlier weeks), and the difference ("extra net revenue");
  - the discount given in the promotion window;
  - a verdict in plain words: "earned more than a normal week, after discounts", "earned
    less …", or "cannot tell: no normal weeks to compare with";
  - a confidence label: firm; weak (only 2 normal weeks); may change (over half its
    revenue still pending when exported); none.
- It writes the same as a readable page, `work/evidence/scorecard/promotion_scorecard.md`,
  for anyone who does not write SQL.
- Same definitions as the pipeline, no new rules: net revenue = quantity × unit price −
  Finance-corrected discount, cancelled lines left out, the bulk buyer left out
  (`promotions.py`, `data_findings.md`).
- It checks itself: it recomputes each promotion window's net revenue from `order_lines`
  and refuses to write if any differs from `promotion_performance` by more than GHS 0.01.
  Run of 16 Dec: no difference.

Result on 16 Dec (`work/evidence/scorecard/run_2026-12-16.txt`): 72 promotions earned more
than a normal week after discounts, 0 earned less, 2 cannot tell (the first two, October
2024, have no earlier weeks). Of the 72: 58 firm, 12 may change, 2 weak.

What it does not show (facts, not measured here):

- Profit: product costs are not in the data, so "earned more" is revenue after discounts,
  not margin.
- Sales moved rather than made: whether shoppers waited for a sale or bought less in the
  days after it. The comparison covers the same hours in earlier weeks, not the days after.
- Customers each promotion brought back later.

## What it is worth to Nana

<your bullets: what decision it lets her make, and which promotions she should not
decide on yet (the "may change" and "cannot tell" rows); what it is worth to Adwoa>

## What it cost

- Build time: <your figure>.
- About 130 lines of code, built-in Spark functions only (no Python functions over rows),
  and one more table.
- About 30 s per run, outside the pipeline, so the 20-min and 3-min targets are
  unchanged. It must be re-run after each pipeline run; until then it shows the previous
  run's figures (its rows carry no run id; <your call: add the pipeline's run_id, or run it
  as a fifth stage>).
