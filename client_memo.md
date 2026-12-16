# Memo to Nana

**From:** Kemoko
**Date:** 16 December 2026
**Subject:** What two years of promotions did, and whether you need a cluster

## What I found

- **The promotions earned more than ordinary weeks, after their discounts.** 72 of 74 brought in more net revenue than the same hours in normal weeks; none brought in less, and 2 (October 2024) have no earlier weeks to compare with. Together: about GHS 280 M more, after GHS 70 M of discounts. On revenue, Marketing is right; on profit, Finance's point is open, because product costs are not in the data.
- **Three export problems changed the answer, and are corrected here.** App orders from March 2025 to April 2026 were stamped an hour late, making 43 promotions look GHS 52.5 M poorer. November 2025 was exported twice, which would have doubled Black Friday 2025 and the November sales. Discounts were missing for the 17 March 2026 fashion sale; Finance's corrections lower its revenue by 14%.
- **One customer is a third of all revenue.** Their bulk orders could swing a promotion's result, so the verdicts leave them out and show their share separately.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| A clean two-year history Adwoa can query | Done; every raw row kept or set aside with a reason | Data findings report |
| Each promotion against ordinary days | Done; one verdict per promotion | Promotion scorecard |
| Finance's corrections, before and after | Done; all 1,884 that match an order line | Data findings report |
| Full rebuild under 20 minutes | Met today: 17 minutes | Measurement report |
| One month updated under 3 minutes | Met today: 2.4 minutes, same result as a full rebuild | Measurement report |

## What I recommend

- **No cluster and no bigger laptop.** Today everything runs on one machine within your targets. Adwoa's script failed because of how it reads the data; a rewritten version reads two years on her laptop in 40 seconds.
- **At triple volume (tested), still no cluster yet, but slower targets.** A full rebuild took 94 minutes and a monthly update 6 minutes, and no single fix brings the update back under 3. I propose under 2 hours for a full rebuild, which is only needed to recover from a failure, and under 7 minutes for a monthly update, which runs about once a month, so a few extra minutes cost Adwoa a short wait. If you need 3 minutes at triple volume, that is when to price a rented cluster, before orders reach 8,000 a day.
- **A failed run delays the answer but never corrupts it.** Tested: re-running recovers.
- **Four decisions I need from you:**
  1. Should returned orders count as sales?
  2. Can we get a fresh export for the periods still marked pending?
  3. Do Finance's five refunds for orders we cannot find come from another system?
  4. Do you agree to 2 hours and 7 minutes as the targets at triple volume?

## What I could not stand behind

- **Profit, and sales moved rather than made:** no product costs, and no measure of shoppers waiting for sales.
- **12 results may still change,** including Black Friday 2024: over half their revenue was still pending when exported.
- **The triple-volume times are one run each;** the 7-minute target needs repeat runs to confirm.
