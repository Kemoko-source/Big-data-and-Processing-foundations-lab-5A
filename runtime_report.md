# Runtime report: Kloud Kart promotion history

<!-- Numbers: from the evidence files named in each section. Conclusions: Kemoko's (marked). -->

## Target

- Full rebuild of the curated history from the exports: **under 20 minutes**.
- One month reprocessed: **under 3 minutes**, touching no other month, with the same result
  as the same month from a full rebuild.
- Both measured, not estimated, today (median of 3 warm runs plus a cold run) and at three
  times today's volume (one run each, see "At 3x volume").

## Method

- **Hardware:** one laptop, Docker Desktop on WSL2 (8 logical CPUs, 15.5 GiB to the VM).
  Spark container: 4 CPUs (`cpu.max=400000 100000`), 6 GiB (`memory.max=6442450944`), no swap,
  recorded in each final-timing file. Pandas "laptop": 2 CPUs, 2 GiB, no swap
  (`memory.max=2147483648`, `memory.swap.max=0`, `cpu.max=200000 100000`).
- **Software:** Spark 4.1.3 in `local[4]`, Iceberg runtime 1.11.0, hadoop catalog `lake`;
  driver memory 4g (ADR-005); Python 3.13.14, pandas 2.2.3, pyarrow 24.0.0 in the Pandas laptop.
- **What is timed:** the pipeline's own clock, from the first stage's start to the last
  stage's commit (`# run … succeeded in N s`), per stage and in total. Output is written
  to the Iceberg tables (not a noop), so commits are included. Spark session start-up is
  outside it (not measured).
- **Cold run:** the Docker VM's page cache is dropped first (`/proc/sys/vm/drop_caches` from a
  privileged one-off container; page cache 408 MiB afterwards), so the exports and the lake
  are read from disk. **Warm runs:** run straight after, with whatever the previous run left
  in the page cache (the VM's cache cannot hold the whole input).
- **Reported figure:** median of 3 warm runs, and the cold run separately. Earlier tuning
  runs are single runs unless marked.
- **Conditions:** nothing else running in the Spark container; laptop on power and kept
  awake (a run on 15 Dec was frozen 14 h by standby and is excluded).
- **Reproduce:** `./scripts/final_timings.sh` (cold, 3 warm full, 3 warm month runs) →
  `work/evidence/final/`. Pandas: `./scripts/baseline.sh …` and
  `work/baseline/single_machine_windows.py` (commands in `work/evidence/baseline/summary.md`).
- **3x runs:** same container, limits and code. The 3x history comes from the shipped
  generator, unmodified, called at scale 3.0 by `work/tools/generate_x3.py` (the generator's
  own command line stops at 2.0); scale multiplies daily orders, so events and order lines
  triple and customers, products and promotions stay the same. Written to its own folder
  (`history_x3` in the data volume, 6.10 GB, 9,317 Parquet files, 978 s to generate). The
  runs write to a separate warehouse
  (`--conf spark.sql.catalog.lake.warehouse=…/warehouse_x3`, the only setting changed), so
  the curated tables were not touched. Reproduce: `./scripts/x3_run.sh` → `work/evidence/x3/`.

## Results

Final runs, 16 Dec 2026, 09:06 to 10:25 UTC, one after another, same code, files in
`work/evidence/final/` (one per run, with the container's cgroup limits).

| Scenario | Runs | Median | Worst | Cold | Target met? |
|---|---|---|---|---|---|
| Full rebuild, all stages | 3 warm + 1 cold | 1,022.9 s = 17.0 min (1,074.1, 1,022.9, 982.4) | 1,074.1 s = 17.9 min | 1,057.3 s = 17.6 min | yes (< 20 min): 177 s to spare at the median, 126 s in the worst run |
| One month (2026-03), all stages | 3 warm | 146.9 s (122.9, 147.3, 146.9) | 147.3 s | not run | yes (< 3 min): 33 s to spare at the median and in the worst run |
| One month equals the full rebuild, no other month touched | 2 months (2026-03, 2025-07) | PASS, 16 of 16 checks | | | yes |

Per stage, median of the 3 warm runs (cold run in brackets):

| Stage | Full rebuild | One month (2026-03) |
|---|---|---|
| events | 856.5 s (cold 883.9) | 72.6 s |
| order_lines | 87.4 s (cold 91.5) | 32.2 s |
| corrections | 26.2 s (cold 25.8) | 20.8 s |
| promotions | 35.4 s (cold 47.1) | 12.4 s |

Every run reconciled: full rebuild 107,923,388 events = 107,493,310 curated + 430,078
quarantined; 5,310,290 order lines = 5,089,479 + 220,811; 1,891 corrections = 1,884 + 7;
74 promotions. Month 2026-03: 4,951,418 events, 233,853 order lines, 1,886 corrections in
scope (1,884 applied, 2 quarantined), 74 promotions.

Cold against warm: the cold run (1,057.3 s) falls inside the warm range (982.4 to
1,074.1 s), so dropping the page cache made no measurable difference. The events stage,
mostly CPU work (parsing, deduplicating, sorting, zstd compression), is 84 % of the
warm median.

### At 3x volume

One run each, 16 Dec 2026, full rebuild 14:24 to 15:58 UTC, then month 2026-03 16:06 to
16:12 UTC; nothing else ran in the Spark container. Files in `work/evidence/x3/`. The full
rebuild's console capture stops after its first lines (the local session holding it was
closed while the job ran on), so its time is taken from `lake.ops.run_log` in the 3x
warehouse: first stage started 14:24:36.3, last stage committed 15:58:43.5
(`work/evidence/x3/full_x3_run_log.txt`). That span is within a second of the pipeline's
own clock: for the 3x month run it gives 352.2 s against the printed 352.5 s.

| Scenario | Today (median) | 3x (1 run) | Growth | Target met at 3x? |
|---|---|---|---|---|
| Full rebuild, all stages | 1,022.9 s = 17.0 min | 5,647.3 s = 94.1 min | 5.5x | no (< 20 min): over by 74.1 min |
| One month (2026-03), all stages | 146.9 s | 352.5 s = 5.9 min | 2.4x | no (< 3 min): over by 172.5 s |

| Stage | Full rebuild: today (median) → 3x | One month (2026-03): today (median) → 3x |
|---|---|---|
| events | 856.5 s → 4,939.5 s (5.8x) | 72.6 s → 209.2 s (2.9x) |
| order_lines | 87.4 s → 423.2 s (4.8x) | 32.2 s → 68.9 s (2.1x) |
| corrections | 26.2 s → 100.9 s (3.9x) | 20.8 s → 38.0 s (1.8x) |
| promotions | 35.4 s → 178.1 s (5.0x) | 12.4 s → 23.9 s (1.9x) |

Both 3x runs reconciled: full rebuild 323,905,752 events = 322,615,406 curated + 1,290,346
quarantined; 15,928,907 order lines = 15,267,386 + 661,521; 5,656 corrections = 5,649 + 7;
74 promotions. Month 2026-03: 14,859,974 events, 703,065 order lines, 5,651 corrections in
scope (5,649 applied, 2 quarantined), 74 promotions. Events are 3.00x today's count in both.

Memory: no process was killed (container `memory.events` at 16:21 UTC: `oom_kill 0` since
the container started two days earlier, so across every run). During the full rebuild, at
15:39 UTC, the container was at its 6 GiB limit (`memory.current` 6,442,180,608 bytes:
4,295,548,928 process memory and 2,001,633,280 file cache, which the kernel can reclaim).
The full rebuild's events sort and write spilled 23,686 MiB to disk, about 3x the
7,865 MiB at today's volume (attempt 6), and took 2,332.0 s against 311 s (Spark UI evidence
below).

### The single-machine alternative

| Run | Data | Result | Time | Peak memory |
|---|---|---|---|---|
| Analyst's script, unmodified, Pandas laptop | full history (107.9 M events) | killed (exit 137, out of memory) | 37.4 s to the kill | 2.05 GiB |
| same | first 3 months, 2 months, 1 month, 30 days, 28 days | killed (28 days: 1 of 3 runs survived) | | 2.02 to 2.06 GiB |
| same | **first 26 days** (2.5 % of events): largest scale surviving every run | 4 of 4 survived | median 8.5 s | 1.93 to 2.04 GiB |
| Rewritten single-machine job (event measures only), Pandas laptop | full history | 351 of 351 windows equal Spark's | median 39.9 s (43.8, 39.9, 37.4) | 0.87 GiB |
| same | 3x volume (kept rows tripled; reading not tripled) | 351 of 351 equal Spark x 3 | 65.7 s (1 run); about 130 s with a true 3x read (estimate) | 1.89 GiB of 2.00 |

Evidence: `work/evidence/baseline/summary.md` and the `.txt` file per run. The analyst's
script dies while still reading the clickstream files. The rewrite reads 2,309 of 9,249 row
groups (the others skipped by footer min/max), 4 columns, and keeps 8.4 M of 90.8 M rows read.
It does not re-implement order lines (clock fix, superseded exports, corrections).

### Spark UI evidence

From the history server (`work/tools/stage_report.py`); stage files in `work/evidence/tuning/`
and, for the 3x runs, `work/evidence/x3/`.

| Run | Stage | Tasks | Task time min / median / max | Shuffle / spill | What it is |
|---|---|---|---|---|---|
| Full rebuild, attempt 6 (`a6_hash_full_stages.txt`) | 30 | 30 | 13.6 / 41.5 / 65.9 s | spill 33,600 MiB memory, 7,865 MiB disk | events final sort and write, the longest stage (311 s) |
| same | 27 | 307 | 0.2 / 0.4 / 36.6 s | 9,022 MiB shuffle write | events read and classify (skew: ADR-004) |
| same | 7 | 303 | 0.1 / 0.2 / 16.7 s | 1,159 MiB shuffle write; spill 3,344 MiB memory, 652 MiB disk | repeated event ids |
| Month 2026-03 before the month-run work (`m0_month_2026-03_r3_stages.txt`) | 21 | 1 | 29.2 s | 433 MiB shuffle read | events month write: one task (ADR-004) |
| same | 82, 83 and 157, 158 | 8 each | | 111 + 20 MiB shuffle written, twice | corrections reading all order lines, twice |
| same | 200 | 110 | 0.4 / 0.9 / 3.8 s | | promotions scanning all 108 M events |
| Full rebuild at 3x (`x3/full_x3_stages.txt`) | 33 | 89 | 36.6 / 105.7 / 175.6 s | spill 102,560 MiB memory, 23,686 MiB disk | events final sort and write, the longest stage (2,332.0 s) |
| same | 30 | 337 | 0.1 / 3.3 / 95.8 s | 27,596 MiB shuffle write | events read and classify (1,130.0 s) |
| Month 2026-03 at 3x (`x3/month_2026-03_x3_stages.txt`) | 21 | 4 | 73.1 / 85.4 / 87.2 s | 1,316 MiB shuffle read; spill 4,800 MiB memory, 1,153 MiB disk | events month write (87.3 s) |

## Before / after

### Full rebuild (events stage; tuning log attempts, single runs)

| Change | Before | After | Change |
|---|---|---|---|
| Starting point | | 1,779.1 s | |
| Fewer paths (9,229 → 459 folders) + hashed id key (attempts 2, 3) | 1,779.1 s | 1,528.0 s | −251 s |
| Content hash only for repeated ids + no persist (attempts 4, 5) | 1,528.0 s | 1,167.6 s | −360 s |
| Hash write distribution instead of range (attempt 6) | 1,167.6 s | 870.9 s | −297 s |
| One aggregate + one broadcast join for duplicates (attempt 1) | 22.0 s | 22.0 s | no gain, not kept |
| All four stages, current code (`tuning/m1_full.txt`) | | 1,089.4 s (events 913.4) | |

### One month (2026-03, all four stages)

| Change | Before | After | Change |
|---|---|---|---|
| Promotions re-measure only windows overlapping the month; corrections read only the month's lines and do not read them twice (m1) | median 197.0 s (204.4, 197.0, 195.0); corrections 46.4 s, promotions 38.2 s | median 160.9 s (160.9, 161.2, 140.6); corrections 22.9 s, promotions 10.5 s | −36.1 s |

Earlier, events stage only, month 2026-02: 120.7 s → 105.9 s (attempts 4, 5) → 117.4 s with
the hash write (one write task, attempt 6).

## File layout experiments

| Experiment | Files | Size | Runtime / bytes scanned | Evidence |
|---|---|---|---|---|
| events, range distribution | 50 | median 30.9 MiB, smallest 0.4 MiB | full rebuild 1,167.6 s | `tuning/a5_range_full_files.txt` |
| events, hash distribution (kept) | 30 | median 53 MiB, smallest 19.2 MiB | full rebuild 870.9 s | `tuning/a6_hash_full_files.txt` |
| order_lines by month (kept) | 24 | median 3.7 MiB | 90 days by day and category: 3 files, 13.9 MB, 0.95 s; one day, one category: 4.6 MB, 0.26 s; two years: 92 MB, 3.13 s | `layout/order_lines_month_vs_day.txt` |
| order_lines by day | 728 | median 124 KiB | 90 days: 90 files, 14.2 MB, 1.05 s; one day: 0.14 MB, 0.22 s; two years: 97 MB, 5.04 s | same |
| Compression zstd (table default, current) | events month 1; order_lines 24 | 65.8 MiB; 88.1 MiB | events month: write 25.5 s, read-all query 3.57 s (69.0 MB read); order_lines: write 18.3 s, Q1 0.80 s (13.9 MB), Q3 2.29 s (92.4 MB) | `layout/compression.txt` |
| Compression snappy | 2; 24 | 94.6 MiB (+44 %); 120.8 MiB (+37 %) | events month: write 21.5 s, query 6.75 s (99.2 MB; runs 4.55 to 7.11 s); order_lines: write 16.5 s, Q1 0.88 s (19.1 MB), Q3 1.97 s (126.7 MB) | same |
| Compression gzip | 1; 24 | 65.3 MiB (−1 %); 85.7 MiB (−3 %) | events month: write 35.3 s, query 3.71 s (68.5 MB); order_lines: write 20.3 s, Q1 0.67 s (13.6 MB), Q3 2.22 s (89.9 MB) | same |
| Compression none | 2; 24 | 181.5 MiB (+176 %); 168.4 MiB (+91 %) | events month: write 22.2 s, query 3.21 s (190.3 MB); order_lines: write 18.9 s, Q1 0.47 s (26.8 MB), Q3 2.86 s (176.6 MB) | same |
| Maintenance (expiry, compaction) | events 37 → 5 snapshots | referenced files 9,650 → 3,230 MiB; all tables about 10.5 → 3.5 GB | run_log 189 files → 1 | `maintenance/README.md` |

Compression method (`work/tuning/compression_experiment.py`, 16 Dec): copies of the events of
2026-03 and of all order lines, written the way the pipeline writes (hash distribution, sorted
within each task) with only `write.parquet.compression-codec` changed; each copy written 3
times (median reported), each query run 4 times (warm median of the last 3). The codec was
read from a data file's Parquet footer. Every codec gave the same rows and the same answer to
every query. The events write includes reading the month from the curated table and sorting
it, the same work for every codec. The first zstd events write (56.7 s) was the session's
first write; the median uses all 3 runs. Percentages are against zstd.

What it shows: gzip is no smaller than zstd (−1 % and −3 %) and writes the events month
9.8 s slower. Snappy writes it 4.0 s faster (the two later zstd writes varied by 2.4 s), with
files 44 % (events) and 37 % (order lines) larger. Against zstd, query times differ by at most
0.6 s, except the snappy events query, whose runs varied by 2.6 s; at these sizes reading is
not the cost. Not measured: a full rebuild with another codec. 24
months at 4.0 s each would be about 96 s (an estimate), close to the 91.7 s spread between
warm full rebuilds, so one run would not show it.

## Did the targets hold?

- Full rebuild under 20 min: yes. Median 1,022.9 s (17.0 min), worst 1,074.1 s (17.9 min),
  cold 1,057.3 s (17.6 min).
- One month under 3 min: yes. Median 146.9 s, worst 147.3 s (2026-03).
- One month equals the full rebuild and touches no other month: yes (16 of 16 checks).
- At 3x (one run each): no for both. Full rebuild 5,647.3 s (94.1 min, 5.5x today's
  median); one month 352.5 s (5.9 min, 2.4x). The straight-line estimate (about 51 min and
  about 7 min) was too low for the full rebuild and too high for the month. The events
  stage is 4,939.5 s of the full rebuild; its sort and write spilled 23,686 MiB to disk.
  The month's events write took 87.3 s (estimated about 88 s, ADR-004). The single-machine
  rewrite matched Spark at simulated 3x but peaked at 1.89 of 2.00 GiB, without a tripled
  read.

## Conclusions

Condensed from the decisions in ADR-001, ADR-004 and ADR-005.

- **Today: Spark in local mode on one machine, no cluster, no bigger laptop.** Both targets
  hold (full rebuild median 17.0 min, month median 146.9 s). Only the Spark pipeline
  processes the order lines, so only it answers the budget question: revenue, Finance's
  corrected discounts and the bulk-buyer split come from there.
- **The single-machine result is evidence about scale, not the answer.** The analyst's
  script survives only the first 26 days (2.5 % of events) in 2 GiB; the rewrite reads all
  107.9 M events in 39.9 s at 0.87 GiB and matches Spark on all 351 windows. Today's problem
  is how the data is read, not the hardware. The rewrite does not process order lines.
- **Margins:** about 3 min on the full rebuild at the median (2.1 min in the worst run) and
  33 s on a month run. For Nana, a miss means a late answer, not a wrong one: every stage
  commits atomically and a re-run recovers (rehearsed 16 Dec, `work/evidence/drills/`).
- **At 3x: one machine, with relaxed targets proposed to Nana.** Measured (one run each):
  full rebuild 94.1 min, month 5.9 min, both over target. No single fix gets a 3x month
  under 3 min: the other three stages alone take 130.8 s, and the run would take about 265 s
  with the events write at zero. Proposed: under 2 hours for a full rebuild (the recovery
  path) and under 7 min for a 3x month (it runs about once a month, so a few more minutes
  cost Adwoa a short wait; the figure is the measured 352.5 s plus today's run spread grown
  2.4x, to be confirmed by a median of 3 runs); both are Nana's to agree. More cores were
  not tried (pinned at 4; more tasks would share the same 6 GiB). If Nana keeps 3 min at 3x,
  a cluster is run and priced before orders pass 8,000 a day (ADR-001).

## Caveats

- Full-rebuild tuning steps are single runs. In the final runs, the same code varied by
  91.7 s between warm full rebuilds (982.4 to 1,074.1 s) and by 24.4 s between month runs
  (122.9 to 147.3 s), so a tuning difference smaller than that is not shown.
- The month figure is for 2026-03 only; 2026-02 has a larger events write (39.1 s against
  29.2 s, ADR-004) and was not timed in the final runs. No cold month run.
- The 3x single-machine run triples memory, not reading.
- Spark at 3x: one full rebuild and one month run, not a median; they cannot show a
  difference smaller than today's run-to-run spread (91.7 s full, 24.4 s month). The full
  rebuild was the first read of the 3x data after it was written, neither the cold nor the
  warm state of the final runs. Its time comes from the run log, not the console (Results).
- The 3x history is the shipped generator at scale 3.0, called past its 2.0 limit: tripled
  orders from the same 300,000 customers and the same products and promotions, not a forecast
  of how Kloud Kart's data will grow.
- The single-machine job covers the event measures only, not order lines.
- One cold run only; the cold state is the Docker VM's page cache dropped, not a reboot (the
  Windows host cache is not involved: data and lake are Docker volumes inside the VM).
- Excluded runs and why: tuning attempt 5 r2 (Docker VM or laptop paused 7 min); the 15 Dec
  July month run (standby, confirmed in the Windows System log).

---
AI use: Claude built the measurement scripts, ran the measurements and drafted this report from the evidence files; the Conclusions condense the decisions and reasoning in my ADRs (ADR-001, ADR-004, ADR-005), and I checked them.
