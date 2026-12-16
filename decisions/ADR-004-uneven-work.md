# ADR-004: No skew fix for now: the uneven tasks come from the layout and the input files, not a hot key, and both runtime targets are met

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Kemoko

## Context

A stage takes as long as its slowest task. The check is the median against the maximum task
time in each stage (DE05 lab reference, "Diagnosing spill and skew"). Measured from the
history server with `work/tools/stage_report.py`:

| Where | Tasks | Task time min / median / max | Evidence |
|---|---|---|---|
| Month reprocess, events write (2026-03, stage 21) | 1 | 29.2 s | `work/evidence/tuning/m0_month_2026-03_r3_stages.txt` |
| Month reprocess, events write (2026-02, stage 27) | 1 | 39.1 s | `work/evidence/tuning/a6_hash_month_2026-02_r1_stages.txt` |
| Full rebuild, events final sort and write (stage 30) | 30 | 13.6 / 41.5 / 65.9 s; spill 33,600 MiB memory, 7,865 MiB disk | `work/evidence/tuning/a6_hash_full_stages.txt` |
| Full rebuild, events read and classify (stage 27) | 307 | 0.2 / 0.4 / 36.6 s | same |
| Full rebuild, events repeated-id keys (stage 7) | 303 | 0.1 / 0.2 / 16.7 s; spill 3,344 MiB memory, 652 MiB disk | same |
| Month reprocess, promotions events scan (stage 200) | 110 | 0.4 / 0.9 / 3.8 s | `m0_month_2026-03_r3_stages.txt` |

Causes, as far as known:

- The month write is one task by design of the layout (ADR-002): hash distribution sends
  each month partition to one writer task, and a month run writes one month.
- Stage 30's spread: likely month size (orders grew from about 2,600 to 4,000 a day); not
  checked task by task.
- Stage 27's 90x gap: task time follows the rows each task reads
  (`work/evidence/tuning/a6_stage27_tasks.txt`, from the history server's task list). 25
  of 307 tasks read 2 to 5 M rows each and take 16.9 to 36.6 s (median 27.4 s); the other
  282 read a median of 43,000 rows and take 0.37 s. 25 of the 30 slowest tasks are in the
  first group. Those 25 tasks read 92.5 M rows, more than the old platform's 35.3 M, so
  they are not only the old platform's month-long files: new-platform data is in them too.
  Which files each task read is not in the task list (not checked). In the first full
  rebuild, the same pattern (stage 17: median 0.9 s, max 128.6 s over 503 tasks) was put
  down to the old platform's month-long files, 4 to 5 M rows each
  (`work/evidence/tuning/log.md`, "Starting point").
- No join or aggregation is shuffled by a hot key. Guests (`customer_id` 0 on the new
  platform, NULL on the old) are not a join key: duplicates are keyed on (`platform`,
  `event_id`), and the only join on `customer_id` (bulk buyer flag) is a broadcast join, so
  nothing is shuffled by customer.
- AQE's skew-join splitting (`spark.sql.adaptive.skewJoin.enabled`, default true, Spark 4.1.3
  docs, `/docs/4.1.3/sql-performance-tuning.html`) applies to joins only, not to writes.

No skew fix is in the code.

## Decision

- I am not adding a skew fix. None of the uneven stages comes from a hot key in a shuffle.
  The one-task month write is a cost of the month layout chosen in ADR-002, and both
  runtime targets are met with it (full rebuild median 17.0 min against 20; month reprocess
  median 146.9 s against 3 min; 3 warm runs each, `runtime_report.md`).
- Two things stay open: which input files make stage 27's heavy tasks (its task list
  shows that task time follows rows read, but not which files each task read), and the
  month write has to be re-measured at 3x, where one task writing a month is the first
  thing likely to break the month target.

## Alternatives considered

### Alternative A: salt the key, or handle a dominant key separately

- **How it would work:** split a hot key into N synthetic keys, aggregate, combine; or
  filter the dominant key out and process it alone.
- **Why it is attractive:**
  - It is the standard fix when one key holds most of the rows in a shuffled join or
    aggregation, and it needs no layout change.
- **Why rejected:**
  - There is no hot key to salt. Guests (customer 0 or NULL) are not a join key,
    duplicates are keyed on (`platform`, `event_id`), and the only join on `customer_id` is
    broadcast, so nothing is shuffled by customer.
  - The slow month write is uneven because of the layout (one month, one writer task), not
    because of a key. Salting would add code and a combine step without touching it.

### Alternative B: range distribution for the write

- **How it would work:** the month's rows are range-partitioned across several writer tasks.
  Measured for the full rebuild in ADR-002 (1,167.6 s against 870.9 s with hash); not
  measured for a month run.
- **Why it is attractive:**
  - It would spread a month's write over several tasks, using the 3 cores that wait today.
  - It is a table property, so no code changes.
- **Why rejected:**
  - In the full rebuild it was 296.7 s slower than hash and wrote 50 smaller files, partly
    because its bound sampling read the rows more than once (ADR-002).
  - For a month run it is not measured, and the most it could save is part of a 29.2 to
    39.1 s write, while the month reprocess already meets its target.
  - It is the first thing to measure for a month run at 3x.

### Alternative C: a finer partition (day) so a month writes as about 30 tasks

- **How it would work:** see ADR-002, alternative B (measured: 728 small files, two-year
  query 61 % slower).
- **Why it is attractive:**
  - A month would be written by about 30 tasks, one per day, so the write would use all 4
    cores.
- **Why rejected:**
  - ADR-002 rejected day partitions on query evidence: 728 small files, a two-year query
    61 % slower, and the 90-day query no faster. Reverting also took two compaction passes.
  - It would trade a 29 to 39 s write in a month run for slower analyst queries every day.
    The queries matter more.

### Alternative D: raise shuffle partitions or the advisory partition size

- **How it would work:** `spark.sql.shuffle.partitions` (default 200) or
  `spark.sql.iceberg.advisory-partition-size` (iceberg.apache.org/docs/1.11.0/spark-configuration/).
  A changed Spark setting needs its own ADR. Not measured.
- **Why it is attractive:**
  - Both are settings, not code, and more, smaller tasks can even out a stage.
- **Why rejected:**
  - Neither is measured, and a changed Spark setting needs its own ADR.
  - They may not reach the uneven stages. Shuffle partitions do not control how input files
    are split for reading, which is where stage 27's gap probably comes from. Whether the
    advisory size would split one month's hash-distributed write over several tasks has not
    been checked.

## Consequences

- **What this buys:**
  - No extra code, settings or layout changes, and the month layout from ADR-002 stays as
    measured.
  - Uneven tasks only change how long a run takes, not its results, so the numbers Nana
    sees are not affected.
- **What this costs:**
  - In a month run, the events write is one task while 3 cores wait: 29.2 s for 2026-03,
    about a fifth of the 146.9 s median month reprocess, and 39.1 s for 2026-02.
  - Stage 27 cannot finish in less than its slowest task (36.6 s, against a median of
    0.4 s). Its slow tasks are the 25 that read 2 to 5 M rows each; which files those are
    is not checked.
  - Stage 30's spill (33,600 MiB in memory, 7,865 MiB to disk) is a separate memory
    question; see ADR-005. Its task spread is mild (maximum 1.6 times the median).
- **What it costs the client if I am wrong:**
  - Late answers, not wrong ones. The full rebuild has about 3 min to spare at the median
    (ADR-001), and the month reprocess 33 s. A slower stage, or a larger month like 2026-02, could push a
    run past its target.
  - Without a fix in place, a slow run would need diagnosis on the day, while a budget
    figure waits.
- **What would make me revisit this:**
  - A month reprocess over 3 min, or a full rebuild over 20 min.
  - Stage 27's heavy tasks growing with new data: if new-platform daily files are among
    them (their 92.5 M rows say some are), the stage grows with each month of history.
  - A new join on `customer_id` that is not broadcast: guests (customer 0 or NULL) would
    then become a hot key.
  - Any stage's maximum task time growing much faster than its median between runs.

## What this survives

- **3x volume (measured, one run, 16 Dec):**
  - The month write did not stay one task. Month 2026-03 at 3x wrote its events in 4 tasks
    (stage 21: 73.1 / 85.4 / 87.2 s, 1,316 MiB shuffle read;
    `work/evidence/x3/month_2026-03_x3_stages.txt`). With a distribution mode other than
    `none`, adaptive query execution splits or coalesces the write tasks toward
    `spark.sql.adaptive.advisoryPartitionSizeInBytes`, measured as in-memory row size
    (Iceberg 1.11.0 docs, spark-writes, "Controlling File Sizes"; checked 16 Dec), and a 3x
    month is big enough to be split. At today's volume it is one task (stage 21: 29.2 s, 433
    MiB shuffle read; `m0_month_2026-03_r3_stages.txt`, same events code and layout; the
    final month runs have no stage report).
  - My estimate of about 88 s for the write was measured at 87.3 s, but for the wrong
    reason. I assumed one task taking 3x longer; it was 4 tasks, each holding less data
    than today's one task (about 330 MiB against 433 MiB) and each taking about 3x as long.
    That points at slower disk work with the container at its memory limit, not at data
    size (an inference, not proven; ADR-001).
  - The month run as a whole took 5.9 min (352.5 s; ADR-001 had estimated about 7 min), so
    it does not survive the 3-min target. The events write is 87.3 s of it; even at zero
    the run would take about 265 s, so no change to the write alone meets 3 min at 3x.
    ADR-001 proposes a 3x month target of under 7 min instead, for Nana to agree. Range
    distribution for a month run (Alternative B) is still worth measuring for margin.
- **A promotion with ten times the usual traffic:**
  - No shuffle is keyed by promotion or customer, so no single task takes the whole
    promotion through a join or aggregation.
  - Its extra rows land in its month, so that month's one-task write grows by them. Not
    measured.
- **Uneven input in stage 27 as the history grows:**
  - The stage can never be faster than its heaviest task (36.6 s today, 2 to 5 M rows). In
    the first full rebuild, the same pattern reached 128.6 s.
  - Not settled whether this is a fixed cost of the history. The old platform covers months
    up to July 2025 only (`data_findings.md`), so its month-long files will not grow. But
    the 25 heavy tasks read 92.5 M rows, more than the old platform's 35.3 M, so
    new-platform data is in them too, and that part may grow with each new month. Which
    files each task read is not checked.
  - Month reprocessing: reprocessing an old-platform month reads a whole month-long folder,
    while a new-platform month reads daily files.

---
AI use: The decisions, reasoning and evidence are mine. Claude drafted the Context section and the "How it would work" lines from my evidence files; a separate Claude session rewrote my reasoning in plainer language, and Claude reviewed the result and argued against weak points, which I revised.
