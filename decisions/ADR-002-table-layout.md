# ADR-002: Curated tables are partitioned by month, written hash-distributed by partition and sorted by time

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Kemoko

## Context

Adwoa queries with SQL: the promotion analysis reads two years by month and category; after
the mid-lab change request, analysts also query the last 90 days by day and category. A
one-month reprocess must rewrite only that month's files. Layout as built:

| Table | Partitioning | Write | Files (16 Dec) |
|---|---|---|---|
| `events` | `months(event_ts)` | `write.distribution-mode=hash`, locally ordered by `event_ts` | 30 files, median 53 MiB, 1,516.8 MiB live |
| `order_lines` | `months(order_ts_corrected)` | hash, locally ordered by `order_ts_corrected` | 24 files, about 3.7 MiB each, 88.0 MiB |
| `quarantine` | `source_table`, `months(period_ts)` | default | 6 files, 23.1 MiB |
| `promotion_windows`, `promotion_performance` | none (370 and 74 rows) | rewritten whole every run | 1 file each |

Parquet compression: zstd, the Iceberg 1.11.0 table default (`write.parquet.compression-codec`,
iceberg.apache.org/docs/1.11.0/configuration/). Measured on 16 Dec against snappy, gzip and
no compression, on one month of events and on all order lines (`runtime_report.md`, File
layout experiments): gzip is about the same size (−1 %, −3 %) and writes the events month
9.8 s slower; snappy writes it 4.0 s faster with files 44 % and 37 % larger; query times
differ from zstd's by at most 0.6 s, except one noisy snappy query.
Target file size: Iceberg default 512 MB (`write.target-file-size-bytes`, same page).

Measured:

1. **Write distribution, events, full rebuild** (`work/evidence/tuning/log.md`, attempts 5
   and 6): range distribution (the default when a table has a sort order) 1,167.6 s, 50
   files, median 30.9 MiB, smallest 0.4 MiB; its bound sampling classified the rows more than
   once (stages of 143 and 108 s). Hash distribution by partition: 870.9 s, 30 files, median
   53 MiB.
2. **Month vs day partitions for order_lines** (`work/evidence/layout/order_lines_month_vs_day.txt`;
   copies with identical rows; median of 3 warm runs; Iceberg scan metrics):

   | Query | By month | By day |
   |---|---|---|
   | files in table | 24, median 3.7 MiB | 728, median 124 KiB |
   | last 90 days by day and category | 3 files, 13.9 MB read, 0.95 s | 90 files, 14.2 MB, 1.05 s |
   | one day, one category | 1 file, 4.6 MB, 0.26 s | 1 file, 0.14 MB, 0.22 s |
   | two years by month and category | 24 files, 92 MB, 3.13 s | 728 files, 97 MB, 5.04 s |

3. **Mid-lab change applied and reverted** (`work/evidence/mid_lab/README.md`): month to day
   on 16 Dec as metadata only (no file rewritten, the 90-day query unchanged across the
   boundary), then back to month the same day after measurement 2. Iceberg reused the
   original spec. Found on the way: compaction after partition evolution rewrites
   old-layout files into the current layout (it turned 23 month files into 897 day files;
   rolled back); the maintenance job now limits it.
4. **Month reprocess isolation:** `month_vs_full.sh` PASS for 2026-03 and 2025-07: only that
   month's files change (`work/evidence/tests/month_vs_full_2026-03_2025-07.txt`).
5. **Cost of hash distribution in a month run:** the month's write is one task (29.2 s for
   2026-03, stage 21; 39.1 s for 2026-02) while 3 cores wait (see ADR-004).

## Decision

- `events` and `order_lines` stay partitioned by month of their time column, written with
  hash distribution by partition and sorted by time within each file. Parquet uses the
  Iceberg defaults (zstd, 512 MB target file size); the two small promotion tables stay
  unpartitioned and are rewritten whole.
- The change request's day partitioning for `order_lines` was applied as metadata only,
  without rewriting files, and checked (checks 1 to 3 PASS). I then measured it against
  month partitioning and reverted it, because the 90-day query was no faster and the
  two-year query was 61 % slower. The evidence is kept: the `before-mid-lab-change` tag and
  files 1 to 13 in `work/evidence/mid_lab/`.

## Alternatives considered

### Alternative A: range distribution (Iceberg's default with a sort order)

- **How it would work:** Spark samples sort-key bounds, then range-partitions the rows
  before writing. Measured in 1 above.
- **Why it is attractive:**
  - It is Iceberg's default with a sort order, so it needs no extra setting.
  - It sorts rows across files, not only within them, which can help time-range pruning.
- **Why rejected:**
  - The events write took 1,167.6 s against 870.9 s with hash, which is 296.7 s (34 %)
    slower. The full rebuild has about 3 min to spare at the median (ADR-001).
  - It wrote 50 smaller files (median 30.9 MiB, smallest 0.4 MiB) against hash's 30
    (median 53 MiB).
  - Its bound sampling read the rows more than once (stages of 143 s and 108 s), and for a
    table partitioned by month, hash by partition already groups each month.

### Alternative B: partition order_lines by day (the change request's suggestion)

- **How it would work:** `REPLACE PARTITION FIELD months(...) WITH days(...)`, metadata only,
  new writes per day. Measured in 2 and 3 above.
- **Why it is attractive:**
  - It matches how analysts now query the last 90 days (by day and category).
  - A one-day, one-category query reads 0.14 MB instead of 4.6 MB.
  - Adopting it is metadata only: no existing files are rewritten.
- **Why rejected:**
  - The query it was meant for did not improve: the last 90 days read 90 files and 14.2 MB
    in 1.05 s, against 3 files and 13.9 MB in 0.95 s by month.
  - The two-year promotion query got slower: 728 files in 5.04 s against 24 files in
    3.13 s (61 % slower).
  - The one-day gain is small in time (0.22 s against 0.26 s), even though it reads 32 times
    less data.
  - It creates 728 small files (median 124 KiB), and compaction after the change turned 23
    month files into 897 day files until it was rolled back.
  - Reverting is not metadata only. March and September had already been written as 61 day
    files, and going back to months took two compaction passes (61 files became 201,
    then 2).

### Alternative C: no partitioning, rely on file statistics

- **How it would work:** one unpartitioned table sorted by time; queries prune by file
  min/max. Not measured. A month reprocess would have to find and replace rows across files
  instead of replacing whole month partitions.
- **Why it is attractive:**
  - It is the simplest layout: no partition choice to get wrong, and no partition change to
    manage later.
  - Files can grow towards the 512 MB target instead of being capped at one month.
- **Why rejected:**
  - A month reprocess has to rewrite only that month's files. Without month partitions, it
    becomes a row-level replace across files, and the `month_vs_full.sh` check that passes
    today relies on whole-partition replacement.
  - Pruning would depend on every write keeping files sorted by time. Not measured.

### Alternative D: also partition or sort by category

- **How it would work:** add category as a partition field or a sort key within the month.
  Not measured; an `order_lines` month file is about 3.7 MiB, probably a single row group
  (not checked).
- **Why it is attractive:**
  - Both measured queries filter or group by category, so data for other categories could
    be skipped.
- **Why rejected:**
  - An `order_lines` month file is about 3.7 MiB, probably a single row group (the Iceberg
    default row-group size is 128 MB; not checked), so there is likely nothing inside it to
    skip. A category partition would split it into smaller files.
  - It was not measured, so there is no evidence it would help.
  - It is worth measuring for events at 3x, where month files would be about 190 MiB.

## Consequences

- **What this buys:**
  - The fastest measured write for events (870.9 s against 1,167.6 s), with fewer, larger
    files (30, median 53 MiB).
  - A month reprocess that only changes that month's files (PASS for 2026-03 and 2025-07).
  - The fastest measured time for the two-year query (3.13 s against 5.04 s by day), with
    the 90-day query the same within noise (runs by month 0.96, 0.86 and 0.95 s; by day
    1.05, 1.35 and 0.91 s).
- **What this costs:**
  - In a month run, hash by partition writes the month with one task while 3 cores wait
    (29.2 s for 2026-03, 39.1 s for 2026-02; see ADR-004).
  - Files far below the 512 MB target (about 3.7 MiB for `order_lines`), because one month
    at today's volume is small.
  - A one-day, one-category query reads 4.6 MB instead of 0.14 MB.
  - Any future partition change needs care: compaction will rewrite old files into the new
    layout unless the maintenance job limits it.
- **What it costs the client if I am wrong:**
  - Mostly slower queries, and the measured differences are under 2 s.
  - Changing the layout is metadata only, but files already written in the new layout must
    be compacted back. On 16 Dec, 61 day files took two compaction passes to get back to
    month files, so a wrong choice is cheap to undo only while few files have been written
    in it.
  - The real risk is maintenance: an unlimited compaction after a partition change could
    rewrite the history into many small files.
- **What would make me revisit this:**
  - Analysts' queries moving mostly to single days or shorter ranges.
  - The single-task month write becoming a large part of the 3-min month target.
  - At 3x, a measured case where category pruning within events month files pays off.

## What this survives

- **3x volume:**
  - A month of `order_lines` would be about 11 MiB, still far below the 512 MB target, so
    month partitions remain the right size. Day files would be about 370 KiB.
  - A month of events would be about 190 MiB, still below the target, but written by one
    task. If that time grows with rows, the 29.2 s write for 2026-03 would be about 90 s
    (estimate, not measured), which is ADR-004's concern.
- **The 90-day pattern if data grows:**
  - It reads 3 or 4 month partitions either way. At 3x that is about 42 MB for
    `order_lines`; day partitions would read about the same bytes from 90 files.
  - Today the two layouts are the same within noise (the runs overlap). I would re-measure
    at 3x before changing the layout.
- **A month reprocess:**
  - It survives: `month_vs_full.sh` passes for 2026-03 and 2025-07, and only that month's
    files change. The check must be re-run after any partition change.
- **Maintenance after a future partition change:**
  - Compaction: it survives because the maintenance job now limits compaction after
    partition evolution, which was found when it turned 23 month files into 897 day files.
  - Expiry and orphans: snapshot expiry and the orphan-file dry run worked across both
    layouts (`work/evidence/mid_lab/` files 6 and 9). Not covered: expiry while a tag still
    points at files in the old layout.

---
AI use: The decisions, reasoning and evidence are mine. Claude drafted the Context section and the "How it would work" lines from my evidence files; a separate Claude session rewrote my reasoning in plainer language, and Claude reviewed the result and argued against weak points, which I revised.
