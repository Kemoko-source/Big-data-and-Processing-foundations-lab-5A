# Improvement beyond the brief: the promotion scorecard

## The problem it solves

- Nana's question is a yes or no for each promotion: did it pay for itself?
  `promotion_performance` answers it in ratios, medians and status codes, which she would
  need Adwoa to translate.
- The table's `revenue_ratio` is already on net revenue after discounts, so a ratio above 1
  does mean more than a normal week after the discount. But the table does not say so in
  words, it gives a ratio rather than an amount of money, and it gives no verdict.
- Reading the ratios alone can mislead. A ratio of 10 next to "no baseline" is not a
  result, because there is nothing to compare with. Next to "provisional" it may still
  change, because over half of that promotion's revenue was still pending when exported.
  Both look like strong results to someone who does not know what the codes mean.
- The bulk buyer is a third of revenue. A reader has to know which figures include them
  and which leave them out, or one customer's orders can decide a promotion's result.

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

- One line per promotion in plain words, on a page she can read without SQL or a
  translator. She can weigh each promotion by its verdict, not by a ratio.
- It shows which results are not ready to decide on: 12 "may change" and 2 "cannot tell",
  plus 2 "weak" that rest on only 2 normal weeks. That is 16 of 74; the other 58 are firm.
- It states its own limits next to the verdicts: revenue after discounts, not profit, and
  no measure of sales moved from the days after a promotion. Those are the points where the
  Marketing and Finance positions can still differ, even with 0 promotions earning less
  than a normal week.
- For Adwoa: she no longer has to translate the table for Nana. Because the scorecard
  refuses to write if its figures differ from `promotion_performance`, she can rely on the
  two agreeing without checking them by hand.

## What it cost

- Build time: about 15 min for the job on 16 Dec (first run 11:03 UTC, final version with
  the run id 11:10 UTC, after a short check of the pipeline's definitions), plus <your
  time> for this write-up.
- About 130 lines of code, built-in Spark functions only (no Python functions over rows),
  and one more table.
- About 30 s per run, outside the pipeline, so the 20-min and 3-min targets are unchanged.
  It must be re-run after each pipeline run. Until then it shows the previous run's
  figures, and the page says which run it was built from.
- Run id: each row carries `pipeline_run_id`, and the page opens with "Built from pipeline
  run 20261216T105307Z-61cc01", the latest run. Anyone can compare it with the latest
  succeeded run in `run_log`.
- It stays a separate job rather than a fifth stage. As a fifth stage, its 30 s would take
  a month run from the 146.9 s median to about 177 s, leaving about 3 s of the 3-min target
  (estimate). That margin is too thin to give away for a page that can run afterwards.

---
AI use: <confirm or correct> Claude built the scorecard job and drafted "What I built" and the cost facts from the code and its run; the problem, its value to Nana and Adwoa, and the run-id decision are mine.
