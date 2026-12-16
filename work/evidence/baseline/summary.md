# Pandas baseline: the analyst's script under the laptop limits

The analyst's `analyst_promo_report.py`, unmodified, in the course's `pandas` service:
2 CPUs, 2 GiB memory, no swap (read from the container's cgroup: `memory.max=2147483648`,
`memory.swap.max=0`, `cpu.max=200000 100000`). Python 3.13.14, pandas 2.2.3, pyarrow 24.0.0.
Run with `./scripts/baseline.sh <data folder> <label>`; one `.txt` per run in this folder.

- **Exit 137** means the kernel killed the process for running out of memory; each such run
  also shows `oom_kill 1` in the container's `memory.events`.
- **Peak RSS** is the script's own peak resident memory (`getrusage` of the child process).
  The container's `memory.peak` is also recorded but includes the page cache.
- **Subsets** (`work/baseline/make_subsets.py`): the first N months are links to the raw
  files; the first N days are filtered copies of the October 2024 files (one October file
  holds 1.5 M rows, so whole files cannot make smaller subsets). The raw exports are only read.

## Results

| Data | Event rows | Order-line rows | Runs | Survived | Wall time (s) | Peak RSS (GiB) |
|---|---|---|---|---|---|---|
| Full history | 107,923,388 | 5,310,290 | 1 | 0 of 1 | 37.4 to the kill | 2.05 |
| First 3 months | 11,655,891 | 552,279 | 1 | 0 of 1 | 7.2 to the kill | 2.05 |
| First 2 months | 6,644,054 | 315,018 | 1 | 0 of 1 | 6.7 to the kill | 2.05 |
| First month | 3,209,902 | 152,021 | 1 | 0 of 1 | 5.3 to the kill | 2.06 |
| First 31 days (filtered copy) | 3,209,902 | 152,021 | 1 | 0 of 1 | 5.3 to the kill | 2.06 |
| First 30 days | 3,122,015 | 147,331 | 1 | 0 of 1 | 5.6 to the kill | 2.06 |
| First 28 days | 2,933,305 | 138,455 | 3 | 1 of 3 | 11.0 (the survivor) | 2.02–2.06 |
| **First 26 days** | **2,750,015** | **129,797** | 4 | **4 of 4** | 9.0, 7.7, 9.2, 8.0 (median 8.5) | 1.93–2.04 |
| First 25 days | 2,633,944 | 124,269 | 1 | 1 of 1 | 9.0 | 1.93 |
| First 24 days | 2,528,496 | 119,396 | 4 | 4 of 4 | 9.3, 9.8, 7.7, 8.2 (median 8.8) | 1.49–1.85 |
| First 21 days | 2,244,551 | 105,782 | 1 | 1 of 1 | 9.5 | 1.70 |
| First 17 days | 1,841,585 | 86,690 | 1 | 1 of 1 | 6.6 | 1.51 |
| First 14 days | 1,490,703 | 70,022 | 1 | 1 of 1 | 6.4 | 1.30 |
| First 7 days | 745,657 | 35,119 | 1 | 1 of 1 | 5.9 | 0.66 |
| First 3 days | 283,166 | 13,329 | 1 | 1 of 1 | 2.2 | 0.39 |

**Largest scale that survived every run: the first 26 days of October 2024**, 2,750,015
events (2.5% of the history's event rows) and 129,797 order lines (2.4%). From 28 days on,
runs are killed; 28 days survived once in three.

Every killed run died while still reading the clickstream files (its last line of output is
`reading N files from …/clickstream`), before the order files or the report.

## Not measured

- **Memory the full history would need.** Between 3 and 26 days, peak RSS grows by about
  690 bytes per event row. A straight line from there gives roughly 70 GiB for the full
  history and roughly 210 GiB at three times the volume. This is an extrapolation, not a
  measurement.
- **A cold run.** All runs above read files that recent runs had already read, so the page
  cache was warm. A cold run needs the cache emptied (restarting Docker Desktop), to be
  recorded in `runtime_report.md`.

## The same question, written to fit the laptop (16 Dec 2026)

`work/baseline/single_machine_windows.py`, in the same `pandas` service (2 CPUs, 2 GiB, no
swap; pandas 2.2.3 and pyarrow only, as the image has them). It computes the event side of
the promotion table (views, cart adds and purchases in all 351 used windows) from the raw
exports with the pipeline's rules (both platforms' type names, a repeated event id counted
once, the same window rules), and checks every window against Spark's
`lake.curated.promotion_windows` (exported with `work/baseline/export_spark_windows.py` to
`spark_windows.csv`). Order lines are not re-implemented (5 % of the rows; clock fix,
superseded exports and Finance corrections).

How it fits: row groups whose footer min/max event time touches no window are skipped (2,309
of 9,249 read); 4 columns are read, in batches of 250,000 rows; each row is kept only if it is
inside a window for its own category or ALL (8.4 M of 90.8 M rows read); ids are 64-bit hashes;
repeated ids are removed in 8 slices by hash.

| Run | Volume | Result | Total (s) | Peak RSS (GiB) | vs Spark |
|---|---|---|---|---|---|
| x1_r1 | 1x | killed (exit 137): whole row groups' ids turned into Python strings | 74 to the kill | over 2 | n/a |
| x1_r1_oom_trace, x1_r2 | 1x | killed after file 9,000, in the old platform's month-long files | | | n/a |
| x1_r3 | 1x | first version that fits (one sort over all kept rows) | 44.4 | 1.06 | PASS 351 of 351 |
| x1_r4, r5, r6 | 1x | final code | 43.8, 39.9, 37.4 (median 39.9) | 0.87 | PASS 351 of 351 |
| x3_r1 | 3x | killed (exit 137) in the single sort over 25 M kept rows (the earlier attempt of this file, an integer overflow in the 3x id offset, was overwritten) | | | n/a |
| x3_r2 | 3x | final code | 65.7 | 1.89 | PASS 351 of 351 (x3) |

What "3x" means here: every file is read once and each kept row is added 3 times with a
distinct id. Memory is a real 3x test; reading and decoding are not tripled (read time 32.5 s,
as at 1x). A true 3x read would add about 2 x 33 s: roughly 130 s, an estimate, not measured.
At 3x the peak is 1.89 of 2.00 GiB: it fits with about 5 % headroom.

Not comparable with the Spark full rebuild (final median 1,022.9 s, `runtime_report.md`): that builds the whole curated
history (every event and order line, deduplicated, clock-fixed, corrected, queryable); this
answers one question from 8.4 M event rows (9 % of the 90.8 M rows read, about 8 % of all 107.9 M).
