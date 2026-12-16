# Mid-lab change request on lake.curated.order_lines, 16 Dec 2026

Request: analysts query the last 90 days by day and category; Finance wants every corrected
row to say why. Decisions (Kemoko): REPLACE the month partition field with day; add
`correction_reason`, not backfilled (it fills when the corrections stage next runs for a
month). Code: `kloudkart/tables.py` (`_ADDED_COLUMNS`, `_PARTITION_CHANGES`), applied by
`jobs/mid_lab_change.py`; checks `tests/mid_lab_checks.py`.

| File | What |
|---|---|
| `1_apply.txt` | Tag `before-mid-lab-change` (snapshot 4983836972247474293), then both changes. PASS metadata only: 0 data files added or removed, snapshot unchanged, 5,089,479 rows |
| `2_month_2026-09.txt` | First write in the new layout: month run 2026-09, 133.3 s; September now 30 day files |
| `3_checks.txt` | Checks 1 to 3 PASS (below) |
| `4_maintenance_two_layouts.txt` | Check 4, first attempt: compaction rewrote the 23 month files into 897 day files (83.6 MiB): `rewrite_data_files` rewrites files of an older partition spec into the current one, so it rewrote the history the change was meant to leave alone |
| `5_rollback_compaction.txt` | `jobs/rollback.py`: order_lines rolled back from the compaction snapshot 2412669810889422381 to 979797450256433849 (the September run's last write); rows unchanged |
| `6_maintenance_fixed.txt` | Maintenance with compaction limited to dates in the new layout: nothing rewritten |
| `7_month_2026-03.txt` | Month run 2026-03 (136.4 s), where 1,884 of the corrections are: fills `correction_reason` |
| `8_checks_after_march.txt` | Checks 1 to 3 PASS again; 1,884 corrected lines, 1,884 with a reason |
| `9_maintenance_month_scope.txt` | The date-range scope from file 6 would have taken in April to August (still month files) once March was rerun: scope is now exactly the months written in the new layout (March, September); nothing rewritten, 83 live files before and after |

## The four checks (DE05 lab reference, "The mid-lab change request")

1. A query spanning the boundary: the last 90 days (3 Jul to 30 Sep 2026) by day and
   category (July, August in month files, September in day files) equals the same query on
   the tag `before-mid-lab-change`: 360 day x category rows, 719,474 lines, 0 differences
   either way. PASS.
2. Older files show NULL for the new partition field: spec 0 files have a NULL day field,
   spec 1 files a NULL month field. PASS.
3. Reconciliation: 5,089,479 rows before and after; `correction_reason` only on corrected
   lines. PASS. The month runs' own reconciliation also balanced (2, 7).
4. Maintenance with two layouts: works once compaction is scoped (6, 9); unscoped, it
   rewrites the old layout (4). Expiry and the orphan dry run work across both layouts.

## For the layout ADR

- Day files are small: order_lines is 88 MiB for 730 days, about 0.12 MiB a day; binpack
  cannot merge across day partitions, so compaction will not grow them.
- Expected, not yet checked in the Spark UI: a month run writes order_lines as about 30 tasks (one
  per day) instead of one. The order_lines stage took 28.8 s for March after the change (25.8 to
  36.6 s before), so no measured difference yet.
- On Iceberg 1.11.0, compaction after partition evolution rewrites old-spec files into the
  current spec unless limited with `where`; the maintenance job limits it.
