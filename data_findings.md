# Data findings — Kloud Kart

> **DRAFT.** Still to do once the pipeline exists: the curated-side reconciliation rows, then
> confirm the Summary's last two statements.

Every number below comes from `work/diagnosis/diagnose.py` (check ids D01–D72) run on the
full `cohort_1` history, Spark 4.1.3 in local[4] mode, container limits 4 CPU / 6 GB.
Outputs are in `work/evidence/diagnosis/` (`checks_history.txt` for D01–D48, then
`checks_history_D49.txt` … `checks_history_D57_D58.txt`, `checks_history_D59_D63.txt` for the
effect on each promotion, `checks_history_D64_D65.txt` for the analyst's method, `checks_history_D66_D68.txt` for
FS2603A, the unknown Finance orders and the re-sent events' effect, `checks_history_D69.txt`
for orders without a purchase event, `checks_history_D70_D71.txt` and `checks_history_D72.txt` for
pending by revenue per window and event ids across platforms). The checks only read the exports.

D59–D63 compare each promotion window with **comparison windows**: the same weekday and
clock hours 1–4 weeks earlier, leaving out any that overlap a promotion or fall before
1 Oct 2024. This is a working definition for measuring only; the definition used in the
promotion-performance table is still to be decided. "Ratio" in D59/D60 is net revenue in
the window divided by the mean of its comparison windows, cancelled lines left out as in
the analyst's report.

## Summary

Three problems in the exports change which promotions look successful. From March 2025 to April 2026 every app order was stamped one hour late, which pushes orders out of the short flash-sale windows and makes 43 promotions' revenue about 18% lower than it should be. One customer buys in bulk, 20 to 200 units per order line where no other customer buys more than 19, and accounts for a third of all revenue. Depending on when it happens to order, it can make a promotion look much better or worse than it was. November 2025 was exported twice, so the current report's method would roughly double revenue for Black Friday 2025 and the three November flash sales. Our figures correct the clock and the duplicate export, show every promotion with and without this customer, and mark 12 promotions as provisional, including Black Friday 2024: each ended in the last days of a month, 2 to 6 days before that month's export, so most of their orders weren't settled when they were exported. Every row in the raw exports is accounted for, either in the cleaned data or set aside with a recorded reason.

Three questions for you: should returned orders count toward net revenue, can you send a fresh export for the periods still marked pending, and do Finance's five refunds for orders we can't find (GHS 1,136) come from another system?

## Reconciliation

Raw side (from the exports) and curated side (counted in the curated tables on 16 Dec 2026, after the final full rebuild and month runs).

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Clickstream rows in the exports | 107,923,388 | | 35,338,244 old platform + 72,585,144 new platform (D01, D07) |
| Exact repeats of an event already exported | | −429,495 | `-resend` file re-sends 10–12 Feb 2026 (D04, D05, D58) |
| Events outside 1 Oct 2024 – 30 Sep 2026 | | −583 | 113 before the start, 470 after the end (D10) |
| Distinct events inside the history | 107,493,310 | | |
| Order lines in the exports | 5,310,290 | | 1,594,772 old schema + 3,715,518 new schema (D14) |
| Second copies of an order line | | −220,811 | 5 Jan 2026 re-export of November 2025, plus 60 lines of 1 Dec 2025 (D08, D43) |
| Distinct order lines | 5,089,479 | | |
| Finance correction rows | 1,891 | | D31 |
| … that correct an exported line | 1,884 | | D33, D48 |
| … repeated rows (same line, same value) | | −2 | D34, D44 |
| … for orders in no export | | −5 | D33, D44 |
| Curated events (`lake.curated.events`) | 107,493,310 | | equals distinct events inside the history |
| Curated order lines (`lake.curated.order_lines`) | 5,089,479 | | equals distinct order lines |
| … with a Finance correction applied | 1,884 | | equals the correction rows that correct an exported line |
| Set aside with a reason (`lake.curated.quarantine`) | 650,896 | | 429,495 `duplicate_event` + 583 `outside_history_window` + 220,811 `superseded_by_later_export` + 2 `duplicate_correction` + 5 `order_not_in_export` |
| Raw rows = curated + set aside | 107,923,388 + 5,310,290 + 1,891 = 113,235,569 | 0 | 107,493,310 + 5,089,479 + 1,884 + 650,896 = 113,235,569 |

## Findings, ranked by risk

### App orders stamped one hour late (Mar 2025 – Apr 2026) — Severity: Critical

- **What it is:** Every app order with a purchase between 1 Mar 2025 00:00 and 30 Apr 2026
  23:59 UTC has an `order_ts` 60–61 minutes after its own purchase event. Web and WhatsApp
  orders, and app orders outside that span, are 0–1 minutes after.
- **How I detected it:** D39 showed promo lines up to, never beyond, 60 minutes after
  their window; D43 showed each export holding orders stamped 00:00–00:59 on the 1st of the
  next month. D49 compared each order's time with its purchase event (two clusters, 0–1
  and 60–61 min); D50 split by channel, city and month; D51 found the exact span; D57
  proved D39 and D43 are this same problem.
- **Scale:** 724,621 orders, every app order in the span, none outside it (D51). Causes
  all 36,406 "after the window" promo lines and all 1,040 lines filed in the previous
  month's export (D57). In promotion windows (D59): 43 promotions (FS2503A–FS2604C and
  BLACKFRI25) are affected; shifting the app orders back one hour moves 23,471 orders into
  their window and 1,616 out, and in-window net revenue for those 43 rises from
  GHS 234.3 M to GHS 286.9 M: GHS 52.5 M, which is 18.3% below the corrected figure
  (equivalently, the correction adds 22.4%). The revenue ratio rises by more than 10% for 31 of
  them, falls by more than 10% for 4 (comparison windows move too), within 10% for 8.
- **Effect on the client's number:** In-window revenue GHS 52.5 M too low across all 43 affected promotions, which is 18.3% below the corrected figure (equivalently, the correction adds 22.4%); the ratio is too low by more than 10% in 31 of the 35 that move that much (D59). Silent: nothing in the report looks wrong.
- **What I did about it:**
  - Keep `order_ts` as it is. Add `order_ts_corrected` and a flag `clock_fix_applied`.
  - Orders with a purchase event: subtract 60 minutes if the channel is app and the order is stamped 59 to 62 minutes after its first purchase event (the D49 gap). The D51 purchase-time span test was tried first and shifted one order wrongly (purchased 30 Apr 2026 23:59:38, gap 0.7 min); in that check, the 59 to 62 minute gap holds exactly the 724,621 app orders of D51 and no order from another channel (`work/evidence/pipeline/orders_clock_rule_check.txt`), so the gap rule shifts those and no others.
  - Orders without a purchase event: subtract 60 minutes if the channel is app and `order_ts` is from 1 Mar 2025 01:00 up to (not including) 1 May 2026 00:00. Orders stamped 1 May 2026 00:00–00:59 are ambiguous: left unshifted, flagged `clock_fix_ambiguous` and logged.
  - Everything downstream uses `order_ts_corrected`.
  - A single-month reprocess for month M reads purchase events from the last hour of month M−1, and the event folders listed under "Folder date is arrival date" for late arrivals.
- **Residual risk:** The fallback and ambiguity rules cover orders without a purchase event. D69 found none in the current exports (0 of 2,894,210 orders), so both rules are guards for future exports.

### One bulk buyer is a third of all revenue — Severity: Critical

- **What it is:** Customer 100001 orders 20–200 units per line; no other customer has a
  line of 20 or more.
- **How I detected it:** D22 (maximum quantity 200), D53.
- **Scale:** 11,849 orders, 35,637 lines, 3,917,399 units, GHS 2,251,787,242.48 net,
  35.41% of all net revenue (D53). In promotion windows (D60): 6.7–56.3% of a window's net
  revenue (mean 35.2%); in comparison windows 0–68.0%. Leaving it out changes the revenue
  ratio by more than 20% for 41 of 72 promotions with comparison windows: 19 up, 22 down.
- **Effect on the client's number:** Ratio only: leaving the buyer out moves 41 of 72 ratios by more than 20%, in both directions (D60). The report's revenue is correct, since the money is real; this is not a data error.
- **What I did about it:**
  - Kept in the data and flagged `is_bulk_buyer`, with the id in config.
  - The table shows figures with and without them, plus their share of each window.
  - The headline ratio excludes them.
  - Alert if any other customer orders a line of 20 or more units.
  - Why comparability gives way here: pending and returns are readings of a definition the analyst could reasonably hold, so we keep them. The bulk buyer is a different case. One customer's order timing makes up 6.7–56.3% of a window's revenue, so a ratio that includes them measures that customer, not the promotion. The with-buyer figure is still shown, so nothing is lost for comparison.
- **Residual risk:** The flag is keyed on one id. A second bulk buyer ordering lines of fewer than 20 units wouldn't trip the alert. Assumes 100001 is one buyer and doesn't itself respond to promotions; if it does, the headline ratio leaves out a real effect (see Could not verify).

### November 2025 exported twice — Severity: Critical

- **What it is:** A second export dated 5 Jan 2026 repeats every November 2025 line
  (plus the 1 Dec 2025 lines that the November export held), with final statuses.
- **How I detected it:** D03 (two exports carrying November orders), D08 (lines in more
  than one export), D09 (status sequences), D43.
- **Scale:** 220,811 repeated lines; 189,799 identical, 31,012 differing only in status,
  none differing in any other column (D08). The analyst's method (every copy, only
  cancelled lines left out), on the recorded clock (D64): in-window net revenue +100.0% for
  FS2511A–C and +103.8% for BLACKFRI25 (GHS 18,177,870.76 → 37,039,292.46: 5,644,264.21 from
  copies with the same status, 12,533,606.55 from copies with another status that is not
  cancelled, 683,550.94 from copies sold before a later cancellation). Orders: equal for
  FS2511A–C, +472 (+5.0%) for BLACKFRI25. Revenue ratio: FS2511A–C 10.24/10.31/35.59 →
  12.55/13.84/49.64; BLACKFRI25 2.13 → 2.17 (its comparison windows are in November too);
  FS2512A 6.46 → 3.23 and FS2512B 12.30 → 7.64 (their comparison windows are in November).
- **Effect on the client's number:** The report's method would show revenue about +100% on 4 promotions (D64); orders +472 (+5.0%) for BLACKFRI25, unchanged for the others. Ratio: FS2511A–C move 23–39%, FS2512A halves, FS2512B falls 38%; BLACKFRI25 barely moves (2.13 → 2.17) because its comparison windows double too.
- **What I did about it:**
  - For any line found in more than one export, the latest export wins.
  - The earlier copies go to quarantine as `superseded_by_later_export`.
- **Residual risk:** Latest-wins assumes a later export is never less correct. D08 found no differences except status, and D65 found 0 lines repeated within one export. FS2511A–C and BLACKFRI25 are also in the clock span. The duplication was measured on the recorded clock, so the two corrections overlap and their effects don't simply add up.

### Event types renamed at the platform switch — Severity: High

- **What it is:** The old platform calls views and cart adds `page_view` and `cart_add`;
  the new platform calls them `view` and `add_to_cart`. `purchase`, `wishlist` and
  `search` keep their names. The analyst's report counts only `page_view` and `cart_add`.
- **How I detected it:** D15 (event column values by platform), noticed again in D68.
- **Scale:** Old platform 26,462,803 `page_view` and 3,610,649 `cart_add`; new platform
  54,353,439 `view` and 7,415,279 `add_to_cart` (D15). Every promotion from FS2508A on
  (43 of 74) lies entirely on the new platform.
- **Effect on the client's number:** The report's method would show 0 views and 0 cart adds for 43 of 74 promotions. Loud: the zeros get noticed. The silent part is the comparison windows that straddle the switch (FS2508A and FS2508B).
- **What I did about it:**
  - Map the old names to the new ones in curated events: `page_view` → `view`, `cart_add` → `add_to_cart`. The new names win because the new platform is current and holds most of the data.
  - Keep the original in `event_type_raw` and record the mapping in a config table.
  - A check fails the run if any event type is unmapped or the set of types differs between platforms.
- **Residual risk:** Views per purchase (15.8) and cart adds per purchase (2.16) are the same on both platforms (D15), so the mapping looks safe. The run fails on any future unmapped type. Comparison windows that straddle the switch (FS2508A/B) depend on the mapping.

### Events sent twice (10–12 Feb 2026) — Severity: Medium

- **What it is:** One file, `ingest_date=2026-02-16/part-…-resend.parquet`, repeats
  events already exported, every column identical.
- **How I detected it:** D04 (repeated `event_id`, all copies identical), D05 (one copy
  always in the `-resend` file), D58 (event dates), D45 (purchase events doubled per order).
- **Scale:** 429,495 extra rows, 0.4% of all events; 11,643 orders show twice as many
  purchase events as lines (D45). No promotion window overlaps the re-sent days; two
  comparison windows do (FS2602C two weeks before, FS2602A one week before), and exactly
  half of their events, purchases included, are second copies (D62). Their event ratios
  (window vs mean comparison window) with and without the copies (D68): FS2602A views
  27.0 vs 33.16, purchases 31.86 vs 38.68; FS2602C views 35.46 vs 44.57, purchases 36.86
  vs 46.2.
- **Effect on the client's number:** Event ratios cut by about 18% for FS2602A and about 20% for FS2602C (D68).
- **What I did about it:** De-duplicate on `event_id`. Keep the copy with the earliest `ingest_date` (the original; D71 found the re-sent copy is always the later one); the rest go to quarantine as `duplicate_event`. If copies ever differ in any column, still keep the earliest, but log it as `duplicate_event_conflict` (D04 finds 0 today). The 429,495 quarantine rows make the reconciliation add up.
- **Residual risk:** Assumes a re-send keeps the original `event_id`; D71 found no `event_id` on both platforms. A re-send with new ids wouldn't be caught by the key. Keep "purchase events per order line" (the D45 check) as a pipeline check to catch it.

### App discounts not recorded for one flash sale (FS2603A) — Severity: Medium

- **What it is:** App lines bought under `FS2603A` on 17 Mar 2026 carry the promo code
  but a discount of 0. Finance's correction list supplies the discount for each line.
- **How I detected it:** D23 (promo lines with zero discount), D47 and D48 (by promo
  code), D33 (each Finance row finds its line), D35 (size of the change).
- **Scale:** 1,884 lines, all in Finance's list; applying them adds GHS 347,812.51 of
  discount (D35, D48). In the FS2603A window (D66): on the recorded clock 837 of the lines
  fall inside it and its net revenue is overstated by 10.9% (GHS 2,026,189.61 vs
  1,827,705.85), ratio 17.68 vs 15.94; on the corrected clock 1,768 lines fall inside it,
  overstated by 14.1% (GHS 2,731,858.69 vs 2,394,819.13), ratio 23.32 vs 20.45.
- **Effect on the client's number:** Revenue overstated by 14.1% on the corrected clock (10.9% on the recorded clock); ratio 23.32 → 20.45 (D66). Fixing the clock makes this finding larger.
- **What I did about it:** Apply the 1,884 Finance rows that match a line.
- **Residual risk:** Assumes Finance's discount values are right; nothing else in the data can confirm them. D48 found no other promotion with zero-discount lines, but a discount that is wrong without being zero wouldn't show up.

### `pending` means "too recent", not an outcome — Severity: Medium

- **What it is:** In the regular monthly exports, lines ordered 1–6 days before the export
  date are about 70% `pending`; lines 7 or more days old are never `pending`.
- **How I detected it:** D09 (pending lines become delivered, cancelled or returned in
  the November re-export), then D52 (share pending by days from order to export).
- **Scale:** 585,104 lines `pending` in the regular exports (the sum of D52's rows), all within 6 days of their
  export (D52). In the November re-export, 31,012 lines changed status: 28,123 to
  delivered, 1,751 to cancelled, 1,138 to returned (D09). In promotion windows (D61): 12
  promotions end 2–6 days before their export and have 68.7–71.7% of their lines
  `pending` (including BLACKFRI24); every other promotion has 0%. BLACKFRI25 is 0% because
  the November re-export carries final statuses. Comparison windows: 0–28.5%. Pending
  lines are 58.7–81.8% of those 12 promotions' net revenue (D64). Of the lines pending in
  the November export, the re-export shows 90.7% delivered, 5.6% cancelled (5.1% of their
  revenue) and 3.7% returned (2.6%) (D65).
- **Effect on the client's number:** About 3.0–4.2% of revenue overstated in 12 promotions (D64, D65); less on the ratio. Cannot be corrected from the data.
- **What I did about it:**
  - Each line takes its status from the latest export that contains it.
  - Pending lines count as sales, the same as the report's method ((a) = (b) outside November, D64).
  - Every promotion window and every comparison window gets a % pending column.
  - Marked provisional if the promotion's own window, or its pooled comparison baseline, is more than 50% pending by revenue. At D65's cancellation rate, that means an expected overstatement of about 2.5% or more. The rule catches exactly the 12 promotions (D70, D72). Every window still shows its % pending.
  - Recommend asking Nana for a fresh export covering the affected periods.
- **Residual risk:** About 3.0–4.2% of revenue in the 12 promotions is probably cancelled later (D65 rates). The pipeline still counts it, and only a fresh export can fix it.

### Finance correction rows that cannot be applied as written — Severity: Low

- **What it is:** Five "customer complaint refund" rows name orders that exist in no
  export; two rows are exact repeats of another row.
- **How I detected it:** D33, D34, D44.
- **Scale:** 5 rows (GHS 1,136.00 in total, the sum of the 5 rows D44 lists) and 2 repeated rows (D44). The 5 were all raised
  on 18 Sep 2026; no event carries their order ids, and their numbers (91.9–97.8 million)
  are far outside the range of every exported order (1,000,000–3,894,209) (D67), so they
  cannot be dated.
- **Effect on the client's number:** None measurable on the promotion figures. The 5 refunds (GHS 1,136) can't be dated, so they can't be placed in any window (D67). The 2 repeated rows set the same `correct_discount_ghs` as the FS2603A rows they repeat, so applying them changes nothing (D31, D34, D44).
- **What I did about it:**
  - The 5 refunds for orders in no export go to quarantine as `order_not_in_export` and are listed for Finance.
  - The 2 repeated rows are applied once; the extra copies go to quarantine as `duplicate_correction`.
- **Residual risk:** If the 5 refunds are real, GHS 1,136 of revenue is overstated somewhere we can't see. Repeats are harmless only because corrections are applied as "set the value", never "add to it". The pipeline checks that each line has exactly one distinct corrected value, and fails the run if a future Finance file gives two different values for the same line (0 such lines today, D34).

### Folder date is arrival date, not event date — Severity: Low

- **What it is:** Old-platform folders are the month an event arrived; new-platform
  folders are the day it was ingested, up to 7 days after it happened.
- **How I detected it:** D11 (folder month vs event month), D12 (ingest lag).
- **Scale:** 158,061 old-platform events in the next month's folder (D11);
  new platform: 62.9 M same day, 9.0 M 1–2 days late, 0.7 M 3–7 days late (D12).
- **Effect on the client's number:** None on either measure: the report and the pipeline both date events by their event time. Engineering risk: a single-month reprocess has to read later folders.
- **What I did about it:** Reprocessing month M reads:
  - old platform (months up to July 2025): the whole folder for month M+1;
  - new platform: daily folders up to 7 days past the end of M;
  - July 2025: both, because it straddles the switch.
- **Residual risk:** Assumes no event arrives more than 7 days late; 7 is the longest lag seen (D12). Add a warning when any event's lag exceeds 7 days.

### No events for two days at the platform switch — Severity: Low

- **What it is:** The old platform's last event is 12 Jul 2025 00:35 and the new
  platform's first is 13 Jul 2025 23:16. No overlap, no duplicates across platforms.
- **How I detected it:** D06 (no overlap), D07 (boundaries), D36 (daily counts).
- **Scale:** 12 Jul: 258 events, 36 orders; 13 Jul: 87 events, 0 orders; a normal
  day around them has 110,000–243,000 events and 2,950–6,420 orders (D36). No promotion
  window or comparison window overlaps the gap (D63).
- **Effect on the client's number:** None on promotions: no promotion or comparison window overlaps the gap (D63).
- **What I did about it:** Change no rows. Mark 12–13 Jul 2025 as `data_gap` in the calendar table. Comparison-window selection leaves those days out, the same way it leaves out promotion overlaps. Note the gap beside July 2025 totals.
- **Residual risk:** The missing days can't be recovered. If the comparison-window definition changes, the `data_gap` exclusion has to carry over. 13 Jul also has 0 orders, so the shop itself may have been down; the cause is unknown.

### Free-gift lines use products before their launch — Severity: Low

- **What it is:** Some `FREEGIFT` lines (and their view, cart and purchase events) name a
  product up to 543 days before its `launched_on` date.
- **How I detected it:** D55, D56.
- **Scale:** 403 order lines, 32 products, 1,864 events; every order line concerned is a
  `FREEGIFT` line at price 0 (D56).
- **Effect on the client's number:** None on revenue: every order line concerned is priced 0 (D56).
- **What I did about it:** Keep the lines and events, and flag them `before_launch`. Don't quarantine them: they carry no revenue, and removing them would leave purchase events without matching order lines.
- **Residual risk:** Assumes `launched_on` is right. If it's wrong, launch-date analysis is affected; revenue isn't.

### Events outside the history window — Severity: Low

- **What it is:** Events dated before 1 Oct 2024 (in a `month=09` folder) or after
  30 Sep 2026 (arrived late).
- **How I detected it:** inventory (`year=2024/month=09`), D01, D10.
- **Scale:** 113 before, 470 after (D10).
- **Effect on the client's number:** 583 events (D10).
- **What I did about it:** Quarantine as `outside_history_window`, with a sub-reason `before_start` or `after_end`. They aren't in curated events.
- **Residual risk:** More late events could arrive in a later export. The quarantine rule handles them automatically; report the count on each run.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Old-platform timestamps have no time zone | They could be in any zone | Hour-of-day profile matches the UTC platform hour for hour (D13); Ghana is UTC+0 all year |
| Order `customer_id` becomes text (`C0161490`) from Aug 2025 | Type and format change | The digits match event customer ids 294,839 of 294,839 times (D20) |
| New platform `customer_id = 0` | Looks like a real customer 0 | Where the old platform has NULL; never on a purchase (D37): it means anonymous |
| Search events have no product or price | Missing values | Only search events, all of them (D17, D24) |
| `FREEGIFT` lines at price 0, discount 0, code not in the calendar | Zero revenue, unknown code | Ordered inside flash-sale windows only, one extra line on some promo orders (D38, D40, D47) |
| Black Friday: 24 h, category `ALL`, hero product in another category | Not a two-hour flash sale; unknown category | A site-wide sale by design (D29, D30, D41) |
| New platform prices in pesewas | 100× the cedi price | ÷100 equals the list price on 92.8% of priced events (old platform in cedis: 92.2%); none are higher; the rest are promo prices or free gifts at 0 (D21) |
| Products at 14.4% and 11.5% of all activity | Suspiciously concentrated | Same share in events and order lines (D54): real demand, a performance concern rather than a data error |
| Lagos among Ghanaian cities | Not in Ghana | Appears on both platforms and in orders (D15, D16). A value that persists across a platform change looks like a real delivery destination, not corruption. Whether Kloud Kart delivers to Nigeria is a business fact the data can't confirm (see Could not verify) |

## Could not verify

- **The 5 Finance refunds (GHS 1,136).** All were raised on 18 Sep 2026 and name order ids from 91.9 to 97.8 million. Exported orders run from 1,000,000 to 3,894,209, and no event carries these ids. We can't tell whether they are orders from another system, typos or test rows (D67).
- **The analyst's report.** It has never produced full-history numbers, so we can't tell whether Nana has seen any of these effects in a partial run.
- **Customer 100001.** Whether it is one buyer or several sharing an account; whether it buys to resell (lines of 20–200 units suggest so, but the data records no customer type); and whether its buying responds to promotions. Its share of window revenue ranges from 6.7% to 56.3% (D60). That could be a response to promotions or just when it happens to order, and with a single customer the data can't tell the two apart.
- **Whether Kloud Kart delivers to Lagos.**
- **Why the app clock was off.** The offset of exactly one hour equals Nigeria's UTC+1, so an app set to Lagos time is one hypothesis. D50 found it affects app orders in every city, which fits an app-wide setting. That's a hypothesis only.
