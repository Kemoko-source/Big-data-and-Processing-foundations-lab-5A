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
