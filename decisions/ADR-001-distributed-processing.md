# ADR-001: No cluster, today or at 3x. Spark in local mode answers the promotion question; at 3x I propose relaxed targets to Nana, with a cluster as the fallback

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
| Spark full rebuild at 3x | same | 3x history (323.9 M events) | missed 20 min; every row reconciled | 5,647.3 s = 94.1 min (1 run) | container at its 6 GiB limit (about 4.0 GiB process, 1.9 GiB reclaimable file cache); never killed |
| Spark one-month reprocess at 3x | same | 2026-03 at 3x | missed 3 min; every row reconciled | 352.5 s = 5.9 min (1 run) | |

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
- At 3x I stay on one machine in local mode and do not rent a cluster yet. The measured 3x
  runs (16 Dec, one run each) missed both targets: 94.1 min for a full rebuild and 5.9 min
  (352.5 s) for a month. Both targets are Nana's, so the new ones below are proposed;
  Nana to agree.
  - Full rebuild: proposed under 2 hours (a working morning), from under 20 min.
    A full rebuild is the recovery path, not the routine one: updates are month runs, and a
    month run equals the full rebuild (16 of 16 checks). A miss delays the answer rather
    than corrupting it, because every stage commits atomically (rehearsed, 16 Dec). Nana sets
    a quarterly budget, so a 94-min recovery does not cost her a decision.
  - Month run: proposed under 7 min at 3x; the 3-min target stays while volume allows. No
    single fix gets a 3x month under 3 min. The stages other than events take 130.8 s
    (order_lines 68.9, corrections 38.0, promotions 23.9), 73 % of the 180 s on their own,
    and even with the events write at zero the run would take about 265 s. Meeting 3 min
    would need the whole events stage cut from 209.2 s to about 37 s (82 %).
  - Why 7 min, in Nana's terms: a month update runs when a month's export or a Finance
    correction arrives, about once a month plus corrections, and Adwoa waits for it before
    she queries that month. A few more minutes once a month cost her a short wait, not a
    day, and Nana's quarterly budget does not see them.
  - Why 7 and not 6 or 10: it is the measured 352.5 s plus today's spread between month
    runs (24.4 s) grown by the month's 2.4x (about 59 s), about 411 s, under 420 s. It is
    not taken from the old straight-line estimate of about 7 min, which forecast a run
    time rather than set a target. The margin (about 68 s) comes from one run and is
    about the size of that expected spread, so the 7 min is confirmed only by a median
    of 3 warm 3x month runs before Nana is asked to rely on it.
  - Why the 3x runs slow down (an inference, not proven): in the events sort and write,
    each task holds and spills about the same at 1x and 3x (1,120 against 1,152 MiB in
    memory, 262 against 266 MiB to disk) but runs about 2.5x slower (median 41.5 s against
    105.7 s). What changed is the container: at 3x it sat at its 6 GiB limit, leaving the
    operating system little room to cache spill and shuffle files, so more of that work
    likely went to disk. That points at disk work, not at each task's working memory.
  - More cores: not tried. Cores are pinned at 4 for this lab, so more cores means another
    machine; and on one machine, more tasks at once would share the same 6 GiB and its file
    cache, which the inference above points at.
  - Cluster: the fallback. If Nana needs a 3x month run under 3 min, or a 3x run passes
    the proposed 7 min or 2 hours, I will run and price the smallest cluster before orders
    pass 8,000 a day.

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
    20 min; 146.9 s against 3 min, medians of 3 warm runs). At 3x it is the fallback, not
    the first step (Decision): it is needed only if Nana keeps the 3-min month target at
    3x, or a 3x run passes the proposed targets.
  - It has not been run or priced, so any claim that it is faster or affordable is a guess.
    Moving data across a network may also make jobs this size slower, not faster; that risk
    has not been measured.
  - It adds ongoing cost and operations work (provisioning, access, monitoring) for a client
    who needs one budget answer. As the lab reference puts it, if local mode is enough, the
    answer is a better-written job.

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
  - Limit: at 3x it misses both original targets, measured: 94.1 min for a full rebuild
    (5.5x today for 3x the data) and 5.9 min for a month (352.5 s, 2.4x), one run each
    (`runtime_report.md`, "At 3x volume").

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
  - Nana's agreement to the proposed 3x targets. If she keeps 3 min for a month at 3x, a
    cluster has to be run and priced before orders pass 8,000 a day.
  - Slower runs at 3x: a full rebuild takes about 94 min, so a failed run costs a morning,
    not 20 minutes, and a routine month update takes about 6 min, not under 3.
- **What it costs the client if I am wrong:**
  - If Spark's `promotion_performance` numbers were wrong, the budget would rest on bad
    numbers. The 351-window match covers the event measures only, not the revenue side.
  - If volume grows faster than expected, month runs pass 3 min before Nana has agreed the
    3x targets, and a full rebuild at 3x (94.1 min) uses most of the proposed 2 hours.
    That delays the answer rather than corrupting it, but a late answer still costs a
    planning cycle.
  - If a cluster turns out to be needed at 3x, renting one costs the delay of setting it up
    and changing the master, warehouse and maintenance settings, not a rewrite of the
    transformations.
- **What would make me revisit this:**
  - Nana keeping the 3-min month target for 3x volume: run and price the smallest cluster
    before orders pass 8,000 a day.
  - A one-month reprocess over 3 min before Nana agrees the 3x targets, or over 7 min
    after; a full rebuild over 2 hours.
  - The rewrite's peak memory going over about 85 % of 2 GiB on real data. The simulated 3x
    run already reached 94.5 %, so the rewrite cannot be counted on at 3x.

## What this survives

- **3x volume (measured, one run each, 16 Dec):**
  - Survives: correctness and memory. Both 3x runs reconciled every row (323,905,752
    events = 322,615,406 curated + 1,290,346 quarantined), and no process was killed, with
    the container at its 6 GiB limit (about 4.0 GiB process memory and 1.9 GiB file cache,
    which the kernel can reclaim).
  - Survives the proposed targets, if Nana agrees: 94.1 min against 2 hours and 5.9 min
    against 7 min. One run each, so the margins (about 26 min and 68 s) are not firm.
  - Does not survive the original targets: 94.1 min against 20 min, 5.9 min against
    3 min. No single code change gets a 3x month under 3 min (Decision).
  - The rewrite was not re-run at 3x. It matched Spark at simulated 3x (351 of 351), but at
    94.5 % of memory, after 1 run, without a tripled read, and without the order lines, so
    it still cannot be counted on.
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
AI use: The decisions, reasoning and evidence are mine. Claude drafted the Context section and the "How it would work" lines from my evidence files; a separate Claude session rewrote my reasoning in plainer language, and Claude reviewed the result and argued against weak points, which I revised. For the 3x update, Claude checked the 3x evidence and set out the options; I chose the decision, and Claude drafted the edits from it.
