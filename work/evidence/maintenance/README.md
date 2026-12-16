# Table maintenance, 16 Dec 2026: what it did

Job: `work/jobs/maintenance.py` (tag, compact, expire, orphans; see its docstring).
Tags: `work/evidence/snapshot_tags.json`.

## Runs, in order

| File | Settings | Outcome |
|---|---|---|
| `report_before.txt` | `--report-only` | state before anything ran |
| `run1.txt` | defaults (expire > 24 h) | tags created; run_log compacted 189 files into 1 and promotion_windows 5 into 1; nothing expired: every snapshot was younger than 24 h (tables written from 10:01 UTC on 15 Dec). The procedures logged "catalog `curated` not found" because the table name was passed without the catalog (fixed). Output cut at 60 lines by the command that ran it |
| `run2.txt` | expire > 6 h, orphans > 1 h | events expired; then stopped: Iceberg refuses an orphan window under 24 h. The job now checks this up front |
| `run3.txt` | expire > 6 h, orphans > 24 h (dry run) | the other tables expired; full before/after; the final tag check failed (Spark 4 dropped the `tag` read option; now `VERSION AS OF '<tag>'`) |
| `run4.txt` | same | nothing left to do; every tagged snapshot readable |

## Effect (`report_before.txt` vs `run4.txt`)

| Table | Snapshots | Files referenced by any snapshot | Live files |
|---|---|---|---|
| events | 37 → 5 | 284 files, 9,650 MiB → 63 files, 3,230 MiB | 30 (unchanged) |
| order_lines | 41 → 11 | 129 files, 483 MiB → 56 files, 208 MiB | 24 (unchanged) |
| quarantine | 78 → 16 | 49 files, 335 MiB → 15 files, 46 MiB | 6 (unchanged) |
| promotion_windows | 12 → 7 | 36 → 27 files | 5 → 1 (compacted) |
| promotion_performance | 12 → 6 | 12 → 6 files | 1 |
| run_log | 189 → 44 | 189 files (the 44 kept snapshots still reference the old one-row files; freed at the next expiry) | 189 → 1 (compacted) |

About 10.5 GB referenced before, about 3.5 GB after. Orphans (dry run, older than 24 h): 0
in every table.

## Findings

- The space was in old snapshots, not in small live files: each full rebuild or month run
  leaves the previous files referenced until expiry. Expiry is the step that matters here.
- Compaction found work only where every write is tiny: run_log (one row per append) and
  promotion_windows. events, order_lines and quarantine have at most one or two files per
  month partition, and binpack never merges across partitions: order_lines' 24 files are
  small (3.7 MiB each) because of the month partitioning, not because of the writes.
- Snapshot ids cited in 15 Dec evidence files (tuning attempts, earlier corrections and
  promotions runs) can no longer be time-travelled to; their numbers stay in the files.
  The 16 Dec full rebuild that replaces them is tagged, as is order_lines before
  Finance's corrections.
- Orphan clean-up cannot use a window under 24 h through the SQL procedure. After a killed
  write (drill 1), the files it left are younger than that: they are listed by the dry run
  only once they are a day old, or removed with the Java Action API (not used here).
