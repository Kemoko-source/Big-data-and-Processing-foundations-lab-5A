# ADR-001: No cluster today. Spark in local mode answers the promotion question; the 3x decision waits for a measured 3x run

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Kemoko

## Context

Nana must set next quarter's promotion budget. Adwoa's Pandas script, the only tool that
answers "what did promotions do", dies on the full history; one person says rent a
cluster, another says buy a bigger laptop. Orders are about 4,000 a day (2,600 two years
ago) and expected to roughly triple within a year.

Measured (all on this machine, pinned limits; full figures in the evidence files):

| Run | Where | Data | Result | Time | Peak memory |
|---|---|---|---|---|---|
| Analyst's script, unmodified | Pandas laptop, 2 CPU / 2 GiB | full history (107.9 M events, 5.3 M order lines) | killed, out of memory (exit 137) | 37.4 s to the kill | 2.05 GiB |
| Analyst's script, unmodified | same | first 26 days (2.5 % of events) | largest scale that survived every run (4 of 4) | median 8.5 s | 1.93 to 2.04 GiB |
| Single-machine rewrite of the event measures (skips file sections outside the promotion windows, 4 columns, filter while reading) | same | full history | 351 of 351 windows equal Spark's | median 39.9 s (3 runs) | 0.87 GiB |
| same | same | 3x volume (each kept row 3 times; reading not tripled) | 351 of 351 equal Spark x 3 | 65.7 s (1 run); about 130 s with a true 3x read (estimate) | 1.89 GiB of 2.00 |
| Spark full rebuild (all stages, whole curated history) | Spark container, local[4], 4 CPU / 6 GB | full history | target < 20 min | median 1,022.9 s = 17.0 min (3 warm runs); worst 17.9 min; cold 17.6 min | not measured (driver set to 4g) |
| Spark one-month reprocess | same | 2026-03 | target < 3 min; equals the full rebuild | median 146.9 s (3 warm runs) | |

What the two jobs do is not the same: Spark builds the whole curated history (every event
and order line deduplicated, clock-fixed (event times put on one clock across the two
platforms), corrected, queryable with SQL); the rewrite answers the promotion event counts
from the 8.4 M event rows inside promotion windows (9 % of the 90.8 M rows it reads, about
8 % of all 107.9 M), and does not re-implement order lines (clock fix, superseded exports,
Finance corrections).

Spark here runs in local mode on one machine: no cluster has been tried or priced. The
lab reference: "If local mode is enough, the honest answer to Nana is a better-written
job, not more hardware" (DE05 lab reference, "Is Spark justified").

Evidence: `runtime_report.md` and `work/evidence/final/` (final timings), `work/evidence/baseline/summary.md`, `work/evidence/baseline/single_machine_*.txt`,
`work/evidence/tuning/log.md`, `work/evidence/tuning/m1_full.txt`.

## Decision

- I will not rent a cluster or buy a bigger laptop for today's volume. Nana's budget
  question (do the discounts pay for themselves?) is answered by Spark in local mode on one
  machine, from the `promotion_performance` table: the revenue ratios, the corrected
  discounts (FS2603A) and the bulk-buyer split all come from order lines, which only Spark
  processes.
- The single-machine rewrite is evidence about scale, not the answer. It shows that the
  heaviest part of the data, the 107.9 M events, fits on the 2 GiB laptop when it is read
  well. That is why more hardware is not needed today.
- I am not deciding 3x yet. Both paths are estimated to miss at 3x, so that decision waits
  for a measured 3x run. I will make that run before orders pass 8,000 a day (double
  today's volume), or earlier if a revisit trigger fires.

## Alternatives considered

### Alternative A: keep the analyst's Pandas script, buy a bigger laptop

- **How it would work:** the same script, unchanged, on a machine with more memory. Its peak
  memory grew by about 690 bytes per event row between 3 and 26 days; a straight line gives
  roughly 70 GiB for today's history and 210 GiB at 3x (extrapolated, not measured).
- **Why it is attractive:**
  - No code changes: Adwoa keeps the tool she already knows.
  - Fast to do: it is a purchase, not a project.
- **Why rejected:**
  - Today the script fits only the first 26 days (2.5 % of events) in 2 GiB. Even that run
    peaks at 1.93 to 2.04 GiB, and the full history is killed at 2.05 GiB.
  - At about 70 GiB today and 210 GiB at 3x (extrapolated), the problem is the script, not
    the laptop. Any machine bought for today's history is outgrown within the year.
  - It pays for hardware to keep a job that reads every column of every row, when the event
    measures need 4 columns and about 8 % of the event rows.

### Alternative B: a better-written single-machine job on the existing 2 GiB laptop

- **How it would work:** `work/baseline/single_machine_windows.py`: pandas and pyarrow only,
  reads only the row groups and columns the question needs. Measured above (event
  measures only).
- **Why it is attractive:**
  - It shows the heaviest data fits on hardware we already have: median 39.9 s at 0.87 GiB
    on the full 107.9 M events.
  - It is correct against an independent build: 351 of 351 windows equal Spark's, today
    and at simulated 3x.
  - It costs nothing to run.
- **Why rejected / where it stops:**
  - It cannot answer the budget question. It counts views, cart adds and purchases, but
    revenue, discount cost, the Finance corrections and the bulk-buyer split come from
    order lines, which it does not process. Extending it to the order lines (about 5 % of
    the rows) would be more work, and it has not been built or measured.
  - It is not everyday pandas: it relies on row-group footers, numpy sorting and id
    hashing. If Adwoa changes it, the 351-window check against Spark is what tells her
    whether it still gives the same answer.
  - At simulated 3x it peaks at 1.89 of 2.00 GiB (94.5 %) after 1 run, and that test did
    not triple the read. A true 3x read is estimated at about 130 s, and its memory has not
    been measured.

### Alternative C: rent a cluster

- **How it would work:** the same PySpark jobs on several machines. Not run or priced.
- **Why it is attractive:**
  - It scales out without rewriting the jobs, since the PySpark code is already written.
  - It is the only option on the table with clear headroom beyond 3x.
- **Why rejected:**
  - Nothing measured today needs it. Local mode meets both targets (17.0 min against
    20 min; 146.9 s against 3 min, medians of 3 warm runs).
  - It has not been run or priced, so any claim that it is faster or affordable is a guess.
    Moving data across a network may also make jobs this size slower, not faster; that risk
    has not been measured.
  - It adds ongoing cost and operations work (provisioning, access, monitoring) for a client
    who needs one budget answer. As the lab reference puts it, if local mode is enough, the
    answer is a better-written job. It stays on the table for 3x.

### Alternative D: Spark in local mode on one machine (what the pipeline uses)

- **How it would work:** the pipeline as built: `run_pipeline.py --full` or `--month`.
- **Why it is attractive / its limits:**
  - Attractive: it is the only option that answers the budget question. It builds the whole
    curated history (deduplicated, clock-fixed, corrected, queryable with SQL), including
    the `promotion_performance` table.
  - Attractive: both targets are met today. The full rebuild takes a median of 17.0 min (under 20),
    and a one-month reprocess takes a median of 146.9 s (under 3 min) and equals the full
    rebuild, so normal updates do not need a full rebuild.
  - Attractive: the same transformations move to a cluster if 3x calls for one. The master
    setting (`local[4]` in `session.py`), the warehouse location (a Hadoop catalog on local
    disk) and the maintenance job's metadata read (`maintenance.py`, from
    `/home/jovyan/lake/warehouse`) would change.
  - Limit: the full rebuild has about 3 min to spare at the median (177 s) and 2.1 min in
    the worst run; the month reprocess has 33 s (`runtime_report.md`).
  - Limit: it needs 4 CPU / 6 GB, which is more than the 2 GiB laptop.
  - Limit: at 3x it would likely miss both targets if time grows with rows (about 51 min for
    a full rebuild and about 7 min for a month; extrapolated, not measured).

## Consequences

- **What this buys:**
  - Nana gets an answer to the actual budget question (revenue against discount cost, with
    Finance's corrections applied), with no cluster spend.
  - A curated, SQL-queryable history for the questions that come after this one.
  - Evidence that today's scale is a code problem, not a hardware problem.
- **What this costs:**
  - A 4 CPU / 6 GB machine or container for Spark, separate from the analyst's laptop.
  - Little margin: about 3 min on the full rebuild at the median (2.1 min in the worst run)
    and 33 s on a month reprocess (`runtime_report.md`).
  - A measured 3x run, which has to happen before orders pass 8,000 a day.
- **What it costs the client if I am wrong:**
  - If Spark's `promotion_performance` numbers were wrong, the budget would rest on bad
    numbers. The 351-window match covers the event measures only, not the revenue side.
  - If volume grows faster than expected, the full rebuild could miss its 20-min target
    right when a budget is due. That delays the answer rather than corrupting it, but a
    late answer still costs a planning cycle.
  - If a cluster turns out to be needed at 3x, renting one costs the delay of setting it up
    and changing the master, warehouse and maintenance settings, not a rewrite of the
    transformations.
- **What would make me revisit this:**
  - Orders passing 8,000 a day: make the measured 3x run.
  - A full rebuild over 20 min, or a one-month reprocess over 3 min.
  - The rewrite's peak memory going over about 85 % of 2 GiB on real data. The simulated 3x
    run already reached 94.5 %, so the rewrite cannot be counted on at 3x.

## What this survives

- **3x volume:** not settled, and this ADR does not claim it.
  - The rewrite matched Spark at simulated 3x (351 of 351), but at 94.5 % of memory, after
    1 run, without a tripled read, and without the order lines.
  - The Spark full rebuild has about 3 min to spare today (median of 3 warm runs), and a
    linear estimate (not measured) puts it near 51 min at 3x. The one-month reprocess is also estimated to go over its
    3-min target.
  - The measured 3x run decides between more cores, a cluster, or relaxed targets.
- **New questions beyond the promotion windows:**
  - The rewrite does not survive these. It reads only the events inside the windows, and it
    has no order lines.
  - Spark's curated history does survive them, because those questions become SQL on data
    that is already deduplicated, clock-fixed and corrected, not a new script.
- **A drill that stops a job mid-write:**
  - The drill has not been run yet. By design, each stage commits atomically, so a stopped
    write leaves the previous snapshot in place, and rerunning the same command recovers.
    [Add the drill result once it has run.]

---
AI use: The decisions, reasoning and evidence are mine. Claude drafted the Context section and the "How it would work" lines from my evidence files; a separate Claude session rewrote my reasoning in plainer language, and Claude reviewed the result and argued against weak points, which I revised.
