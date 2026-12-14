# Data findings — Kloud Kart

> **DRAFT.** Facts and counts are filled in from the checks. Sections marked
> **[Kemoko]** are judgement calls still to be written: ranking, severity, effect on
> Nana's numbers, what was done, residual risk. Findings are listed in the order they
> were found, not yet ranked.

Every number below comes from `work/diagnosis/diagnose.py` (check ids D01–D58) run on the
full `cohort_1` history, Spark 4.1.3 in local[4] mode, container limits 4 CPU / 6 GB.
Outputs are in `work/evidence/diagnosis/` (`checks_history.txt` for D01–D48, then
`checks_history_D49.txt` … `checks_history_D57_D58.txt`). The checks only read the exports.

## Summary

**[Kemoko]**

## Reconciliation

Raw side (from the exports). The curated-side rows are added when the pipeline exists.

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
| Curated events / order lines / quarantine | *pipeline* | | |

## Findings, ranked by risk

**[Kemoko]**: order and severity. Listed here in order of discovery.

### App orders stamped one hour late (Mar 2025 – Apr 2026) — Severity: [Kemoko]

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
  month's export (D57).
- **Effect on the client's number:** [Kemoko]
- **What I did about it:** [Kemoko]
- **Residual risk:** [Kemoko]

### `pending` means "too recent", not an outcome — Severity: [Kemoko]

- **What it is:** In the regular monthly exports, lines ordered 1–6 days before the export
  date are about 70% `pending`; lines 7 or more days old are never `pending`.
- **How I detected it:** D09 (pending lines become delivered, cancelled or returned in
  the November re-export), then D52 (share pending by days from order to export).
- **Scale:** 585,104 lines `pending` in the regular exports, all within 6 days of their
  export (D52). In the November re-export, 31,012 lines changed status: 28,123 to
  delivered, 1,751 to cancelled, 1,138 to returned (D09).
- **Effect on the client's number:** [Kemoko]
- **What I did about it:** [Kemoko]
- **Residual risk:** [Kemoko]

### November 2025 exported twice — Severity: [Kemoko]

- **What it is:** A second export dated 5 Jan 2026 repeats every November 2025 line
  (plus the 1 Dec 2025 lines that the November export held), with final statuses.
- **How I detected it:** D03 (two exports carrying November orders), D08 (lines in more
  than one export), D09 (status sequences), D43.
- **Scale:** 220,811 repeated lines; 189,799 identical, 31,012 differing only in status,
  none differing in any other column (D08).
- **Effect on the client's number:** [Kemoko]
- **What I did about it:** [Kemoko]
- **Residual risk:** [Kemoko]

### Events sent twice (10–12 Feb 2026) — Severity: [Kemoko]

- **What it is:** One file, `ingest_date=2026-02-16/part-…-resend.parquet`, repeats
  events already exported, every column identical.
- **How I detected it:** D04 (repeated `event_id`, all copies identical), D05 (one copy
  always in the `-resend` file), D58 (event dates), D45 (purchase events doubled per order).
- **Scale:** 429,495 extra rows, 0.4% of all events; 11,643 orders show twice as many
  purchase events as lines (D45).
- **Effect on the client's number:** [Kemoko]
- **What I did about it:** [Kemoko]
- **Residual risk:** [Kemoko]

### One bulk buyer is a third of all revenue — Severity: [Kemoko]

- **What it is:** Customer 100001 orders 20–200 units per line; no other customer has a
  line of 20 or more.
- **How I detected it:** D22 (maximum quantity 200), D53.
- **Scale:** 11,849 orders, 35,637 lines, 3,917,399 units, GHS 2,251,787,242.48 net,
  35.41% of all net revenue (D53).
- **Effect on the client's number:** [Kemoko]
- **What I did about it:** [Kemoko]
- **Residual risk:** [Kemoko]

### App discounts not recorded for one flash sale (FS2603A) — Severity: [Kemoko]

- **What it is:** App lines bought under `FS2603A` on 17 Mar 2026 carry the promo code
  but a discount of 0. Finance's correction list supplies the discount for each line.
- **How I detected it:** D23 (promo lines with zero discount), D47 and D48 (by promo
  code), D33 (each Finance row finds its line), D35 (size of the change).
- **Scale:** 1,884 lines, all in Finance's list; applying them adds GHS 347,812.51 of
  discount (D35, D48).
- **Effect on the client's number:** [Kemoko]
- **What I did about it:** [Kemoko]
- **Residual risk:** [Kemoko]

### Finance correction rows that cannot be applied as written — Severity: [Kemoko]

- **What it is:** Five "customer complaint refund" rows name orders that exist in no
  export; two rows are exact repeats of another row.
- **How I detected it:** D33, D34, D44.
- **Scale:** 5 rows (GHS 1,136.00 in total) and 2 repeated rows (D44).
- **Effect on the client's number:** [Kemoko]
- **What I did about it:** [Kemoko]
- **Residual risk:** [Kemoko]

### No events for two days at the platform switch — Severity: [Kemoko]

- **What it is:** The old platform's last event is 12 Jul 2025 00:35 and the new
  platform's first is 13 Jul 2025 23:16. No overlap, no duplicates across platforms.
- **How I detected it:** D06 (no overlap), D07 (boundaries), D36 (daily counts).
- **Scale:** 12 Jul: 258 events, 36 orders; 13 Jul: 87 events, 0 orders; a normal
  day around them has 110,000–243,000 events and 2,950–6,420 orders (D36).
- **Effect on the client's number:** [Kemoko]
- **What I did about it:** [Kemoko]
- **Residual risk:** [Kemoko]

### Events outside the history window — Severity: [Kemoko]

- **What it is:** Events dated before 1 Oct 2024 (in a `month=09` folder) or after
  30 Sep 2026 (arrived late).
- **How I detected it:** inventory (`year=2024/month=09`), D01, D10.
- **Scale:** 113 before, 470 after (D10).
- **Effect on the client's number:** [Kemoko]
- **What I did about it:** [Kemoko]
- **Residual risk:** [Kemoko]

### Folder date is arrival date, not event date — Severity: [Kemoko]

- **What it is:** Old-platform folders are the month an event arrived; new-platform
  folders are the day it was ingested, up to 7 days after it happened.
- **How I detected it:** D11 (folder month vs event month), D12 (ingest lag).
- **Scale:** 158,061 old-platform events in the next month's folder (D11);
  new platform: 62.9 M same day, 9.0 M 1–2 days late, 0.7 M 3–7 days late (D12).
- **Effect on the client's number:** [Kemoko]
- **What I did about it:** [Kemoko]
- **Residual risk:** [Kemoko]

### Free-gift lines use products before their launch — Severity: [Kemoko]

- **What it is:** Some `FREEGIFT` lines (and their view, cart and purchase events) name a
  product up to 543 days before its `launched_on` date.
- **How I detected it:** D55, D56.
- **Scale:** 403 order lines, 32 products, 1,864 events; every order line concerned is a
  `FREEGIFT` line at price 0 (D56).
- **Effect on the client's number:** [Kemoko]
- **What I did about it:** [Kemoko]
- **Residual risk:** [Kemoko]

## Looked wrong, is not wrong

Candidates from the checks. **[Kemoko]** to confirm each one, and to move any you disagree
with into the findings above.

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Old-platform timestamps have no time zone | They could be in any zone | Hour-of-day profile matches the UTC platform hour for hour (D13); Ghana is UTC+0 all year |
| Order `customer_id` becomes text (`C0161490`) from Aug 2025 | Type and format change | The digits match event customer ids 294,839 of 294,839 times (D20) |
| New platform `customer_id = 0` | Looks like a real customer 0 | Where the old platform has NULL; never on a purchase (D37): it means anonymous |
| Search events have no product or price | Missing values | Only search events, all of them (D17, D24) |
| `FREEGIFT` lines at price 0, discount 0, code not in the calendar | Zero revenue, unknown code | Ordered inside flash-sale windows only, one extra line on some promo orders (D38, D40, D47) |
| Black Friday: 24 h, category `ALL`, hero product in another category | Not a two-hour flash sale; unknown category | A site-wide sale by design (D29, D30, D41) |
| New platform prices in pesewas | 100× the cedi price | ÷100 equals the list price on 92.8% of priced events (old platform in cedis: 92.2%); none are higher; the rest are promo prices or free gifts at 0 (D21) |
| 1st-of-month orders in the previous month's export | Wrong month | All are app orders explained by the one-hour clock (D57) |
| Promo lines after the window closed | Outside the promotion | All are app orders explained by the one-hour clock (D57) |
| Products at 14.4% and 11.5% of all activity | Suspiciously concentrated | Same share in events and order lines (D54): real demand, a performance concern rather than a data error |
| Lagos among Ghanaian cities | Not in Ghana | [Kemoko]: consistent across both platforms and orders (D15, D16) |

## Could not verify

**[Kemoko]**
