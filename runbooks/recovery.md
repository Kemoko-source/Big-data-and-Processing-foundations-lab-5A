# Runbook: Kloud Kart promotion history (Lab 05A)

For an on-call teammate who has never seen the code. Every command runs from the repo root
in Git Bash. The pipeline turns the raw exports (website and app events, monthly order
exports, Finance's corrections) into curated Iceberg tables. Adwoa queries those tables
with SQL, and Nana's promotion budget figures come from
`lake.curated.promotion_performance`.

## 1. What runs, and where

- One Spark container (`kk05a-spark-1`, 4 CPU, 6 GB, no swap) and a history server
  (`kk05a-spark-history-1`, http://localhost:18080).
- One driver, four stages in order: events → order lines → Finance corrections → promotion
  tables. Each stage commits each table atomically and writes `started` and `succeeded` or
  `failed` rows to `lake.ops.run_log`.
- Tables: `lake.curated.events`, `lake.curated.order_lines`, `lake.curated.quarantine`,
  `lake.curated.promotion_windows`, `lake.curated.promotion_performance`, `lake.ops.run_log`.
- Raw exports under `/home/jovyan/data/history` are evidence: never modify, move or delete
  them.
- **One Spark job at a time.** Every `./scripts/submit.sh` command starts its own driver
  with 4g of heap (ADR-005), including maintenance, rollback, `month_vs_full.sh` and SQL by
  hand. Two drivers do not fit in the 6 GB container. Before starting anything, check that
  nothing is running:

  ```bash
  ./scripts/dc.sh exec spark pgrep -af org.apache.spark.deploy.SparkSubmit   # no output = nothing running
  ```

  (Tested 16 Dec while a job ran: this pattern finds it. `pgrep -af spark-submit` does
  not, because the Java process's command line does not contain "spark-submit".)

## 2. Start, stop and check the job

Start:

```bash
./scripts/submit.sh jobs/run_pipeline.py --full              # whole history, about 17 to 18 min
./scripts/submit.sh jobs/run_pipeline.py --month 2026-03     # one month, about 2.5 min
```

Stop (steps 2 to 5 tested on 16 Dec, `work/evidence/drills/rehearsal_stop_*`: `pkill`
stopped the job, `submit.sh` exited with 143, no process was left, the tables kept their
previous snapshots, and re-running the same command recovered in about 2 min. Step 1,
Ctrl-C, was not tested):

1. Press Ctrl-C in the terminal that ran `submit.sh`.
2. Check whether the job is still running inside the container:
   `./scripts/dc.sh exec spark pgrep -af org.apache.spark.deploy.SparkSubmit`
3. If it is, stop it: `./scripts/dc.sh exec spark pkill -f org.apache.spark.deploy.SparkSubmit`
4. Run step 2 again until it prints nothing.
5. Confirm the stop in `run_log` (a `started` row with no end row, query below) and in the
   history server (the application is listed as incomplete).

Check:

- Exit code of `submit.sh`: 0 = every stage succeeded and reconciled; non-zero = stopped,
  with the reason in the last lines of output.
- `lake.ops.run_log`. Run SQL by hand with `./scripts/sql.sh "<one SQL statement>"` (about
  10 s; it starts its own Spark driver, so only when no job is running, section 1).
  Queries:

  ```sql
  -- the last runs, newest first
  SELECT run_id, stage, mode, month, status, logged_at, seconds,
         rows_in_scope, rows_curated, rows_quarantined, message, spark_app_id
  FROM lake.ops.run_log
  ORDER BY logged_at DESC
  LIMIT 20;

  -- stages that started and never ended (a stopped or running job), newest first.
  -- Older rows can be earlier interrupted runs (one from 15 Dec is there): look at the
  -- run_id of the incident only.
  SELECT s.run_id, s.stage, s.mode, s.month, s.logged_at
  FROM lake.ops.run_log s
  WHERE s.status = 'started'
    AND NOT EXISTS (SELECT 1 FROM lake.ops.run_log e
                    WHERE e.run_id = s.run_id AND e.stage = s.stage
                      AND e.status IN ('succeeded', 'failed'))
  ORDER BY s.logged_at DESC;
  ```

- The `detail` column of a `succeeded` row holds the snapshot id each stage committed
  (for example `snapshot_order_lines`, `snapshot_quarantine`), so a run's snapshots can be
  found from `run_log`.
- History server: http://localhost:18080, the run's application id is `spark_app_id` in
  `run_log`.

## 3. Healthy, stuck or dead

| Sign | Healthy | Stuck | Dead |
|---|---|---|---|
| `run_log` | `started` then `succeeded` for each stage | a stage started, no end row, the job still running (section 1 check), and past the run time limit below | `started` with no end row (a job stopped mid-write), or `failed` with a message |
| Run time | full about 17 to 18 min, month about 2.5 to 3 min | full past 25 min, or month past 5 min (targets: 20 min and 3 min) | |
| History server | stages completing | no stage completing for 5 min, or one task running over 5 min (the slowest task measured in the current pipeline is 65.9 s, ADR-004) | application listed as incomplete |
| Container | `oom_kill 0` in `memory.events` | | exit 137 / `oom_kill` above 0 |

Container memory check:
`./scripts/dc.sh exec spark cat /sys/fs/cgroup/memory.events`

A stuck job is stopped (section 2), then handled as a job stopped mid-write (4.1).

## 4. When something fires

### 4.1 A job stopped mid-write (drill 1)

Facts:

- Iceberg commits are atomic: a write either commits a new snapshot or leaves the table at
  its previous snapshot. A reader never sees half a write.
- A stopped stage leaves a `started` row with no matching end row in `run_log`.
- Files the stopped write had already written stay on disk, referenced by no snapshot
  (orphans). Seen in the 16 Dec rehearsal: a month run stopped 62 s in left one partial
  14.2 MiB events file for March, in no snapshot (`all_files` count 0), while the table
  stayed at its previous snapshot.
- A stage writes more than one table, one commit each: events then quarantine; order_lines
  then quarantine; corrections MERGE into order_lines then quarantine. In a run, order_lines
  is committed twice: first with the exported discounts (order lines stage), then with
  Finance's corrections (corrections stage).

Steps:

1. **Find what was being written.** Run the "started and never ended" query (section 2).
   Note the `run_id`, stage, mode and month.
2. **Check each table's state.** For the stage's tables, list the last snapshots:
   `./scripts/submit.sh jobs/rollback.py <table>`; it prints the current snapshot (main
   branch). Compare it with the snapshot id in the `detail` of the last `succeeded` row for
   that stage. If they are the same, the stopped run committed nothing to that table.
3. **Could an analyst have seen a half-written result?** Not within one table: the stopped
   table is still at its previous snapshot (step 2 shows it). Across tables, yes: stages
   commit in order, so if the run stopped in a later stage, the earlier tables already hold
   this run's data while the later ones hold the previous run's. For example, new
   order_lines with the previous run's promotion_performance, or order_lines without
   Finance's corrections if it stopped between the order lines and corrections stages. Tell
   Adwoa not to rely on the tables until step 5 passes.
4. **Recover:** check that nothing is running (section 1), then re-run the same command. No
   rollback is needed.
5. **Check:** exit code 0; every stage of the new `run_id` has `started` then `succeeded` in
   `run_log`; and the curated and quarantined counts match the last good run of the same
   mode (for a full rebuild, the counts in ADR-003). For a month run, also do the month
   check in section 5, step 4.
6. Tell Adwoa the tables are good again, and write the post-mortem (section 7).

Clean-up of what the failed run left:

```bash
./scripts/submit.sh jobs/maintenance.py --report-only     # snapshots, files, sizes
./scripts/submit.sh jobs/maintenance.py --orphans-older-than-hours 24                    # also tags, compacts, expires (> 24 h, keeps 5 and tagged); lists orphans
./scripts/submit.sh jobs/maintenance.py --orphans-older-than-hours 24 --delete-orphans   # the same, then deletes the orphans
```

Fact: the job only looks at orphans older than 72 hours unless told otherwise
(`--orphans-older-than-hours`, default 72), and Iceberg refuses anything under 24 hours (the
job checks this up front). So orphans from a run stopped today can be deleted from tomorrow
with `--orphans-older-than-hours 24`, or after 3 days with the default.

In the meantime, leave the orphans where they are. This is safe because no snapshot refers
to them, so no reader or re-run ever reads them. They only take disk space, and the lake
volume has 919 GB free (ADR-005). Never delete files under the warehouse by hand: telling an
orphan from a live file needs the table's metadata, which is what the job uses. The next
day, once the incident is closed, run the first command, check its list of orphans, then
delete.

### 4.2 A changed column in a new export (drill 2)

Facts:

- Before reading, every Parquet file's columns are checked against the known contracts. A
  file that matches none stops the run with `SchemaContractError`, listing the files and
  the missing and unexpected columns against each contract (`work/jobs/kloudkart/sources.py`).
  Nothing is written.
- Finance's CSV is read with an explicit schema, PERMISSIVE; a row that does not parse goes
  to quarantine as `unparseable_row`.

Steps:

1. Read the error: which files, and which columns are missing or unexpected.
2. Nothing was written, so the tables still hold the last good run. Nothing to roll back.
   Do not edit, rename or move the raw file.
3. Decide what the change is. The export's owner decides whether it is a rename, a new field
   or a mistake: Kloud Kart, which produces the exports (the brief names no person for
   them). The pipeline owner (Kemoko) asks through Nana, with the error's column list.
4. If it is a mistake: the owner re-sends a corrected file. Re-run the same command.
5. If it is a rename or a new field: add a new contract in `sources.py` for files from this
   export on, rather than editing the old one, so the earlier files still match their own
   contract. Map the renamed column to the existing name.
6. Check the change does not alter the numbers: run a full rebuild (so the new contract is
   used everywhere), then `./scripts/month_vs_full.sh <new month> <a month the change does
   not touch>`. Every stage must reconcile, and promotion_performance for windows outside
   the new month must not change.
7. Tell Adwoa: the tables are correct up to the previous export; the newest export is held
   until its format is confirmed, and you will tell her when it is in.

### 4.3 A reconciliation check fails

Fact: each stage checks that every raw row in scope is curated or quarantined; if not, the
run stops with a non-zero exit and a `PipelineCheckError` message. The check runs **after**
the stage has committed its tables (events, order lines and corrections stages all write
first, then count what was written).

Steps:

1. Read the `PipelineCheckError` message: the stage, and the counts that do not add up. In
   `run_log`, compare `rows_in_scope` with `rows_curated` + `rows_quarantined` for that stage.
2. The failed stage has committed its tables, so they now hold numbers that do not
   reconcile. Roll them back (section 6) before anyone queries them, to the snapshots in the
   `detail` of the last good run.
3. Do not re-run hoping it passes. Rows that are neither curated nor quarantined mean
   either a bug or a new shape in the data, and a re-run gives the same result.
4. Find the missing rows: the raw keys in scope that appear in neither the curated table nor
   quarantine. Fix the cause in the code, then re-run and check as in 4.1, step 5.
5. Tell Adwoa which table is affected and that it has been rolled back to its last good
   state.

### 4.4 Finance's file gives two different values for one line

Fact: the corrections stage stops and names the lines (ADR-003). It stops before the MERGE,
so nothing from Finance's file is applied.

Steps:

1. Copy the named lines (order, line, the two values) from the error.
2. The pipeline owner (Kemoko) asks Kloud Kart's Finance team which value is right,
   through Nana (the brief names Finance as a team, not a person). Do not
   pick one yourself (ADR-003, Alternative E).
3. Meanwhile: the order lines stage has already committed, so order_lines holds the
   exported discounts without Finance's corrections, while promotion_performance is still
   from the previous run. Tell Adwoa and Nana that the budget figures are those of the last
   complete run, and not to compute discounts from order_lines until the re-run.
4. When Finance sends a corrected file, re-run the same command and check as in 4.1, step 5.

### 4.5 Quarantine growing

Who and when: the pipeline owner (Kemoko) reads the quarantine counts after every run and
compares them with the previous run of the same mode.

Query, from `run_log`:

```sql
SELECT run_id, stage, mode, month, rows_in_scope, rows_quarantined
FROM lake.ops.run_log
WHERE status = 'succeeded'
ORDER BY logged_at DESC
LIMIT 20;
```

For the reasons:

```sql
SELECT source_table, reason, count(*) AS n
FROM lake.curated.quarantine
GROUP BY source_table, reason
ORDER BY source_table, n DESC;
```

Expected counts from the full rebuild of 16 Dec (ADR-003): `duplicate_event` 429,495;
`outside_history_window` 583; `superseded_by_later_export` 220,811; `duplicate_correction`
2; `order_not_in_export` 5; every other reason 0.

It needs looking at when a reason appears that was 0 before, or a count rises in a month
that had no new export. Find the files the rows came from (`source_file` column), and decide
with the source's owner whether it is a new pattern (change the rules, with an ADR) or a bad
delivery (ask for a re-send).

## 5. Re-run one month safely

```bash
./scripts/submit.sh jobs/run_pipeline.py --month 2026-03
KEEP_FULL=1 ./scripts/month_vs_full.sh 2026-03   # optional proof: re-runs the month, compares with the last full rebuild
```

Fact: a month run replaces only that month's files; the promotion tables are recomputed for
the windows that overlap the month (ADR-002, ADR-003).

Steps and checks:

1. Check that nothing is running (section 1).
2. Run the month. Expect about 2.5 to 3 min; call it stuck past 5 min (section 3). A month
   up to July 2025 is on the old platform and reads one month-long folder instead of daily
   files, so it may take longer (ADR-004).
3. Check: exit code 0, and all four stages of the new `run_id` show `started` then
   `succeeded` in `run_log` with mode `month` and the right month.
4. To prove the month is right, after the run has finished: `KEEP_FULL=1
   ./scripts/month_vs_full.sh <month>`. It runs the month again itself (another 2.5 min)
   and checks that the month equals the last full rebuild and that no other month's files
   changed. It compares with the snapshots saved at that full rebuild
   (`work/evidence/tests/snapshots_full.json`), so it is only valid while no new export
   files for the month have arrived since, and while those snapshots exist (maintenance can
   expire them once they are over 24 hours old, unless tagged or among the last 5). Without `KEEP_FULL=1` it refuses unless the latest run
   in `run_log` is a full rebuild. Otherwise, run a full rebuild first.
5. If it fails, do not run another month on top of it. Treat it as section 4.3.

## 6. Roll a table back

```bash
./scripts/submit.sh jobs/rollback.py lake.curated.order_lines              # list the last snapshots and the current one
./scripts/submit.sh jobs/rollback.py lake.curated.order_lines <snapshot>   # roll back (metadata only)
```

Facts:

- A rollback moves the table's current snapshot back to an earlier one in its history; no
  data file is rewritten. The later snapshots stay until expired, but `rollback.py` only
  goes back: returning to a later snapshot needs Iceberg's `set_current_snapshot`
  procedure, which no script here offers.
- Tags (`work/evidence/snapshot_tags.json`) name known-good snapshots, e.g.
  `before-corrections-2026-12-16` on `order_lines`. Read one with
  `SELECT ... FROM lake.curated.order_lines VERSION AS OF '<tag>'`.
- Maintenance expires snapshots older than 24 h, keeping the last 5 and every tagged one.
  Once a snapshot has expired, it cannot be rolled back to.
- `rollback.py` does not write to `run_log`.

When it is safe to roll back:

- A run finished, but its results are wrong (for example, a bad Finance file was applied),
  and the cause is not fixed yet. A rollback puts back the last good state while the cause
  is found.
- Every table built by the bad run goes back to the snapshots of the same earlier run.
  promotion_windows and promotion_performance are built from events and order_lines, so
  rolling back either of those means rolling back both promotion tables too. Take each
  table's snapshot id from the `detail` of that earlier run's `succeeded` rows in `run_log`.
- The target snapshots still exist (tagged, or among the last 5 and under 24 h old), and no
  job is running.
- `run_log` is not rolled back. It keeps the bad run's rows, which is the record of what
  happened. Note the rollback (tables, snapshot ids, time) in the post-mortem.

A re-run is better than a rollback when the run simply stopped (atomic commits mean there is
nothing to undo, section 4.1) or when the cause is fixed: re-running the same command
produces the correct state directly.

When it is not safe:

- While any job is running.
- One table on its own, when other tables were built from it: the tables would disagree.
- To a snapshot that has expired, or that is about to: do not run maintenance during an
  incident, because expiry could remove the snapshot you need. Tag it first if you need to
  keep it.
- When a later good run has committed on top of the bad one: rolling back would throw away
  the good run too. Re-run instead.

## 7. After an incident

- Write a post-mortem in `postmortems/` within a day (template: timeline from your own logs,
  detection and how long it took, effect on the client's numbers and for how long,
  contributing factors, what went well, follow-ups with owners).
- Update this runbook with anything that did not work as written.
