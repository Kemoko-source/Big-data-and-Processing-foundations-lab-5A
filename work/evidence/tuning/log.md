# Tuning log: events stage

Every attempt, in order, including the ones that did not help. One change at a time.
Machine: Spark container 4 CPU / 6 GB / no swap, Spark 4.1.3 local[4], driver memory 4g,
all other Spark settings at their defaults (resources/spark-defaults.conf). Timings are
warm (data in the OS page cache) unless marked cold.

## Starting point (code as of commit adea937)

| Run | Scope | Seconds | Evidence |
|---|---|---|---|
| full rebuild | 107,923,388 rows | 1,779.1 (job), 1,790.9 (app) | `pipeline/run1_full_events.txt`, `pipeline/run1_full_events_stages.txt` |
| month 2026-02, run 1 | 4,849,196 rows | 205.1 (stage) | `pipeline/run0_month_2026-02_stages.txt` |

Where the full rebuild's time went (history server, `work/tools/stage_report.py`):

| Step | Seconds | Evidence |
|---|---|---|
| Classify every row and persist to local disk (stage 17) | 666 | 503 tasks; median 0.9 s, max 128.6 s: the tasks holding the old platform's large files carry 4-5 M rows each |
| Curated write: range sample, shuffle, global sort (stages 31-36) | about 490 | final sort in 27 tasks, 33 GB spilled in memory, 7.8 GB to disk |
| Repeated-id aggregate (stages 9-14) | about 420 | reduce side coalesced by AQE to 5 and 10 tasks; 3.7-6.9 GB spilled per stage |
| Listing 9,199 files (stage 1) | 95 | before any row is read |
| Type check, counts, quarantine write | about 100 | |

## Layer timings, month 2026-02 (noop writer, median of 3 in one session)

`work/tuning/bench_events.py`; evidence `tuning/bench_layers_2026-02.txt`, `tuning/bench_joins_2026-02.txt`.

| Layer | Median s |
|---|---|
| read both platforms side by side | 4.9 |
| + month filter | 3.8 |
| + content hash | 4.6 |
| repeated-id aggregate alone | 4.6 |
| type-map join alone | 5.4 |
| products join alone | 4.4 |
| reasons without duplicate handling | 7.1 |
| full classify (current: anti-join + semi-join + window) | 22.0 |
| full classify, candidate "one aggregate + one broadcast left join" | 22.0 |
| full classify + persist DISK_ONLY + count | 40.2 |

Reading: the duplicate handling costs about 15 s of the 22 (an extra read of every row
plus the broadcast), whichever way it is written; persisting to disk adds another 18 s.

## Attempts

| # | Change | Before | After | Kept? | Evidence |
|---|---|---|---|---|---|
| 0 | (bench session used local[*] and no UTC zone: re-run with the pipeline's own session builder) | | | n/a | first `bench_layers_2026-02.txt` run, overwritten |
| 1 | duplicate handling as one aggregate + one broadcast left join, instead of anti-join + semi-join + window | 22.0 s (noop) | 22.0 s (noop) | no: no gain | `bench_layers_2026-02.txt` |
| 2 | pass Spark folders instead of file paths where a folder's files are all wanted (`sources.collapse_to_folders`); full: 9,229 paths become 459 | month 2026-02: 120.7 s (median of 205.1, 120.7, 112.0) | month 2026-02: 117.1 s (1 run). First attempt failed safely: `reference/` was collapsed though it also holds `promotions.csv`, Spark read the CSV as Parquet, nothing written; fixed to compare every file Spark would read | full run pending | `pipeline/run0_month_2026-02_r2.txt`, `_r3.txt`, `a2_folders_month_2026-02_failed_csv.txt`, `a2_folders_month_2026-02.txt` |
| 3 | repeated-id search on `xxhash64(platform, event_id)` instead of the text id; candidates still ranked by the real id | month 2026-02: 117.1 s | month 2026-02: 116.6 s (1 run; one month is too small to spill, so no change expected) | yes (see full run below) | `a3_hashkey_month_2026-02.txt` |
| 2+3 | full rebuild with both (each acts on its own stages, read separately below) | 1,772.0 s stage / 1,779.1 s run | **1,523.1 s stage / 1,528.0 s run** (−249 s, 1 run each). Same counts: 107,923,388 = 107,493,310 + 430,078 | yes | `a2a3_full.txt`, `a2a3_full_stages.txt` |
| 4 | content hash computed only for rows whose id repeats (about 860 K), not all 108 M | classify 22.0 s (noop, month 2026-02) | classify 18.3 s (noop, median of 3) | yes | `bench_a4_hash_repeated_only_2026-02.txt` |
| 5 | no persist of the classified rows: each write classifies itself; the repeated id keys are cached instead; rows in scope and late arrivals counted straight from the exports; counts by reason read from the written quarantine table | month 2026-02: 116.6 s (after #2, #3) | month 2026-02 with #4: **105.9 s** (median of 109.3, 105.9, 101.8). Run r2 excluded: 534.0 s, with no Spark job between 12:07:40 and 12:14:44 (the Docker VM or laptop was paused) | yes | `a4a5_month_2026-02_r1.txt` … `_r4.txt` |
| 4+5 | full rebuild with both | 1,523.1 s stage / 1,528.0 s run (after 2+3) | **1,162.6 s stage / 1,167.6 s run** (−360 s; 1 run, idle spark-sql session present). Same counts: 107,923,388 = 107,493,310 + 430,078 | yes | `a4a5_full.txt`, `a4a5_full_stages.txt` |
| 6 | events table: `WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY event_ts` (write.distribution-mode range → hash; sort within each write task instead of across the table). Layout change, decided by Kemoko; needs the layout ADR | month 2026-02: 105.9 s (range) | month 2026-02: 117.4 s (1 run): the whole month is one partition, so the write runs in **1 task** (39.2 s) instead of 5. Full rebuild: 1,162.6 s stage / 1,167.6 s run (range) → **867.3 s stage / 870.9 s run** (−295 s, 1 run each; this run was also the first with no idle spark-sql session, so part of the gain may be that). Same counts. Layout: 30 files, median 53.0 MiB, smallest 19.2 MiB (range: 50 files, median 30.9 MiB, smallest 0.4 MiB); 24 monthly partitions in both | yes, pending Kemoko's confirmation and the layout ADR | `a6_hash_month_2026-02_r1.txt`, `_stages.txt`, `a6_hash_full.txt`, `a6_hash_full_stages.txt`, `a6_hash_full_files.txt`, `a5_range_full_files.txt` (snapshot 163114178550189679 via versionAsOf), `work/tuning/show_events_props.py`, `work/tuning/events_files.py` |

Stage-level reading of 2+3 (before → after, from the two stage reports):

| Step | Before | After |
|---|---|---|
| file listing | 95 s (9,199 tasks) | under 15 s (not among the stages over 15 s) |
| repeated-id aggregate | about 420 s; reduce in 5 + 10 tasks, 3.7-6.9 GB spilled in memory per stage | 111 s (62.7 + 48.3); reduce in 20 tasks, 9.6 GB in memory / 1.8 GB to disk |
| classify + persist | 666 s, max task 128.6 s | 610 s, max task 109.2 s |
| curated write, final sort | 285 s, 27 tasks, 33 GB / 7.8 GB spilled | 299 s, 27 tasks, 32 GB / 7.5 GB spilled (unchanged, as expected) |

The two together (2+3) saved less than the two stage gains add up to (about 95 + 300 s): other
stages ran somewhat slower in this run (e.g. one 503-task scan 129 → 162 s). With one run
each, that is within run-to-run variation we have not measured yet for the full rebuild.

Where the 4+5 full rebuild's time went (`a4a5_full_stages.txt`):

| Step | Seconds | Note |
|---|---|---|
| event-type check | 38 | |
| repeated id keys, cached | 89 (67 + 22) | spills 2.9 GB in memory / 0.6 GB to disk |
| rows in scope + late arrivals | 22 | |
| curated write | about 835 (37 + 143 + 108 + 213 + 335) | range distribution classifies the rows more than once (bound sampling, then the shuffle), then sorts in 27 tasks with 34.6 GB / 8.1 GB spilled |
| quarantine write | about 134 (32 + 102) | |

Where the attempt-6 full rebuild's time went (`a6_hash_full_stages.txt`): the range
write's bound-sampling stages (143 + 108 s in 4+5) are gone; the curated write is now
about 554 s (32 + 211 + 311), of which the final sort is 311 s in 30 tasks with 33.6 GB /
7.9 GB spilled. Quarantine write about 136 s, repeated id keys 100 s, type check 23 s,
scope count 18 s.

Note on run 1 of month 2026-02 (205.1 s): the next two runs of the same code took 120.7 and
112.0 s. The likely cause is that February's files were not yet in the OS page cache
(a cold read); not confirmed.

Note on the environment: an idle `spark-sql` session (started 10:55 UTC, about 620 MB
resident, 1-2% CPU) shared the Spark container during the runs from 10:55 on, including
the 2+3 full rebuild and the #4/#5 runs. Final timings for the runtime report must be taken
with nothing else running in the container. The session (pid 97578, left running after its
window was closed) was stopped at about 14:07 UTC, just before the attempt-6 full rebuild.

Note for the write-size attempt (planned): `write.spark.advisory-partition-size-bytes` does not exist in Iceberg 1.11.0
(the configuration page's write properties list only `write.spark.fanout.enabled`). Write
task size is set by the Spark session option `spark.sql.iceberg.advisory-partition-size`
(iceberg.apache.org/docs/1.11.0/spark-configuration/, "Spark SQL Options"); with
distribution mode not `none`, AQE sizes the write tasks
(iceberg.apache.org/docs/1.11.0/spark-writes/, "Controlling File Sizes"). Changing it is a
Spark setting, so it needs an ADR.

# Tuning log: month run, all four stages

Target: one month reprocessed in under 3 minutes (180 s), all stages, nothing outside the
month rewritten. Month 2026-03, `run_pipeline.py --month 2026-03`, Spark local[4].

## m0: baseline (code as of the promotions-stage commit)

| run | events | order_lines | corrections | promotions | total (s) |
|---|---|---|---|---|---|
| r1 | 82.5 | 31.0 | 46.4 | 37.6 | 204.4 |
| r2 | 76.0 | 28.7 | 47.4 | 38.2 | 197.0 |
| r3 | 74.0 | 32.5 | 43.8 | 38.2 | 195.0 |

Median 197.0 s: over the target. Files: `m0_month_2026-03_r1..3.txt`; stages of r3 in
`m0_month_2026-03_r3_stages.txt` (history server, app local-1797352980509).

Where corrections and promotions spent their time (r3):
- corrections: stages 82/83 read the whole of `order_lines` (two years) for the join and
  the set of known orders (111 + 20 MiB shuffle written). Stages 157/158 then read it
  again for the quarantine write: the MERGE writes `order_lines`, and Spark drops every
  cached plan that reads a table when that table is written, so the cached rows were
  recomputed.
- promotions: stage 200 (110 tasks, 32.8 s) reads all 108 M events, and stage 202 (25.9 s,
  overlapping) the order lines, to re-measure all 370 windows, though only windows that
  overlap the month can change.

## m1: both stages read only what the month can change

- promotions: a month run re-measures only the windows that overlap month M, reading events
  and order lines only for those windows' time span (a range filter Iceberg prunes on);
  every other window keeps its stored measures. If the window definitions differ from the
  stored ones (calendar or data gaps changed), all windows are measured. The performance
  table is still recomputed from all 370 windows.
- corrections: a month run reads month M's order lines, plus a lookup by order id for the
  correction rows that match nothing in M and were raised in M (the only rows that can
  still be in scope or belong to another month). The rows to quarantine are copied out
  before the MERGE, so nothing is recomputed after it.
- found while doing this, fixed in the same change: the corrections stage named its reject
  reason `reason`, which replaced Finance's own `reason` column, so the quarantine payload
  showed our reason instead of Finance's text. Renamed to `reject_reason`.

Check: full rebuild, then `month_vs_full.sh 2026-03 2025-07`, now also comparing the two
promotion tables (whole table, every column except run_id).

### m1 results, month 2026-03

| run | events | order_lines | corrections | promotions | total (s) |
|---|---|---|---|---|---|
| r1 | 76.8 | 44.2 | 21.8 | 10.5 | 160.9 |
| r2 | 76.1 | 36.6 | 30.3 | 11.0 | 161.2 |
| r3 | 71.6 | 29.6 | 22.9 | 10.4 | 140.6 |

Median 160.9 s (m0: 197.0 s), under the 180 s target with about 19 s to spare. Corrections
median 22.9 s (m0 46.4), promotions 10.5 s (m0 38.2): a March run re-measures 20 of the
277 used windows (July: 13). Events and order_lines are unchanged code; their spread
(order_lines 29.6 to 44.2 s) is run-to-run noise on the same input. r1 is the month run
inside the first test log (below); r2, r3 in `m1_month_2026-03_r2.txt`, `_r3.txt`.

The margin is thin for 3x volume: events (about 75 s) is now the largest part of a month run.

### m1 checks

First attempt, not valid as a month-vs-full test (kept as
`work/evidence/tests/month_vs_full_2026-03_2025-07_run1_no_full_rebuild.txt`): the full
rebuild was started without `--full`, so `run_pipeline.py` exited at argument parsing
(exit 2) and the test compared against the tables left by the m0 month runs (old code).
Result: every check PASSED except March's quarantine contents (2 rows each way).
`m1_quarantine_diff_2026-03.txt` shows the only difference is the payload's `reason` key:
`duplicate_correction` in the old rows, Finance's own text in the new ones. This is the
bug fixed above, so it shows the fix working.
Also in that log: the July month run reports 2,572 s for order_lines and 48,304 s for
corrections. The laptop was in standby: the Windows System log shows Modern Standby entered at 17:01:12 (about 2.5 min into the run, during order_lines), sleep at 17:43:37 and the return from low power at 07:07:49 on 16 Dec; the run finished at 07:09:15. Those timings are not used.

Second attempt: full rebuild (`m1_full.txt`), then `month_vs_full.sh 2026-03 2025-07`.
Result: overall PASS, 16 of 16 checks (`work/evidence/tests/month_vs_full_2026-03_2025-07.txt`):
for both months, events, order_lines and quarantine have the same rows as the full rebuild
and changed files only in that month; both promotion tables are identical to the full
rebuild's, every column except run_id.

Full rebuild with the m1 code (`m1_full.txt`, single run): 1,089.4 s (18.2 min) = events
913.4 + order_lines 104.3 + corrections 27.8 + promotions 37.5. Under the 20-minute target
by 1.8 min; events took 913.4 s against 870.9 s in attempt 6 with unchanged events code,
so run-to-run spread on the full rebuild is at least 40 s. Not enough margin for 3x volume.

Month runs inside that test: 2026-03 125.1 s, 2025-07 124.8 s (each straight after the
full rebuild or another month run; single runs, not in the median above).
