# Kloud Kart promotion history (DE05 Lab 05A)

Two years of Kloud Kart storefront and order exports (1 Oct 2024 to 30 Sep 2026),
curated into Apache Iceberg tables in the catalog `lake`, to measure what each
promotion actually did and whether the job needs distributed processing.

## Prerequisites

- Docker Desktop (or Docker Engine with Compose v2), about 8 GB free RAM and 12 GB
  free disk.
- Git Bash on Windows (or any bash) for the scripts in `scripts/`.

## Set up and generate the data

```bash
./scripts/setup_env.sh cohort_1   # creates .env: cohort + random Jupyter token (never printed)
./scripts/dc.sh build spark       # course image with Spark swapped for the pinned 4.1.3
./scripts/dc.sh up -d             # JupyterLab + Spark (local mode) + Iceberg runtime 1.11.0

# Generate the exports into the data volume (the output folder must not exist yet).
./scripts/dc.sh exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/dev --scale 0.02'
./scripts/dc.sh exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/history'
```

JupyterLab is at `http://localhost:8888/lab`. The token is the `JUPYTER_TOKEN` line in
`.env`; open the file to copy it rather than printing it in a terminal.

## Environment

| Item | Value | Where it is set |
|---|---|---|
| Spark container | 4 CPUs, 6 GB, no swap | `resources/docker-compose.yml` (provided, unmodified) |
| Pandas "laptop" | 2 CPUs, 2 GB, no swap | same |
| Spark | 4.1.3 (the course image ships 4.1.2) | `docker/spark/Dockerfile`, applied by `docker/compose.override.yml` |
| Iceberg runtime | 1.11.0 for Spark 4.1 / Scala 2.13 | `resources/spark-defaults.conf` |
| Base image | `quay.io/jupyter/pyspark-notebook:2026-07-13@sha256:edec05f8…fd04c59` | `docker/spark/Dockerfile` |

`scripts/dc.sh` runs `docker compose` on the provided file plus the override, with
the repo-root `.env`, and refuses to start with an empty `COHORT`.

Every Spark job runs in `local[4]` (the container's CPU quota is 4, but the JVM sees 8
CPUs) with the session time zone set to UTC; see `work/jobs/kloudkart/session.py`.

## Data diagnosis

Read-only checks on the exports; the findings are written up in `data_findings.md`.

```bash
# inventory: file counts, folder layout, every distinct Parquet schema (reads footers only)
./scripts/dc.sh exec spark python /home/jovyan/work/diagnosis/inventory_exports.py /home/jovyan/data/history

# all checks (D01-D72) on the full history: D01-D48 took 35 min (measured),
# D49-D58 took 30-50 s each, D59-D63 94 s, D64-D65 82 s, D66-D68 115 s, D69 54 s,
# D70-D71 246 s and D72 45 s, on the staged copy
./scripts/submit.sh diagnosis/diagnose.py /home/jovyan/data/history > work/evidence/diagnosis/checks_history.txt

# selected checks on the copy staged by the last full run (about 1 min)
./scripts/submit.sh diagnosis/diagnose.py /home/jovyan/data/history --reuse-staged --only D49,D50
```

`diagnose.py` reads the exports once and writes a side-by-side copy of the clickstream and
order lines as plain Parquet to `/home/jovyan/lake/scratch/diagnosis/<dataset>/`, a
scratch folder in the lake volume that nothing else reads; every check then reads that
copy. Before reading, every Parquet file's schema must match a known contract in
`work/jobs/kloudkart/sources.py`, or the run stops and names the files.

## Pandas baseline

The analyst's script, unmodified, in the course's `pandas` service (2 CPUs, 2 GB, no swap).
Results and method: `work/evidence/baseline/summary.md`.

```bash
# the full history (killed for running out of memory after about 40 s)
./scripts/baseline.sh /home/jovyan/data/history history_full

# subsets for the largest surviving scale: first N months (links to the raw files) or
# first N days of October 2024 (filtered copies), in /home/jovyan/lake/scratch/baseline
./scripts/dc.sh exec -T spark python /home/jovyan/work/baseline/make_subsets.py \
    /home/jovyan/data/history /home/jovyan/lake/scratch/baseline 1 2 3 d24 d26 d28
./scripts/baseline.sh /home/jovyan/lake/scratch/baseline/days_26 days_26
```

Each run writes `work/evidence/baseline/<label>.txt`: the script's output, exit code
(137 = killed for running out of memory), wall time, the script's peak resident memory and
the container's memory counters. A run that finishes also writes `<label>.csv`.

## Deliverables

| Deliverable | Where |
|---|---|
| Data diagnosis | `data_findings.md` |
| Pipeline: full rebuild, one-month reprocess, promotion-performance table, table maintenance | `work/jobs/run_pipeline.py`, `work/jobs/maintenance.py` (below) |
| ADRs | `decisions/ADR-001` … `ADR-005` |
| Measurement report | `runtime_report.md` |
| Runbook | `runbooks/recovery.md` (written 16 Dec, before the first drill) |
| Post-mortems | `postmortems/` (one per drill, after each drill) |
| Improvement: promotion scorecard | `improvement.md`; `work/jobs/scorecard.py` writes `lake.curated.promotion_scorecard` and `work/evidence/scorecard/promotion_scorecard.md` |
| Memo to Nana | `client_memo.md` |

Reading order: the memo for the answer; `data_findings.md` for what is wrong in the exports;
the ADRs (ADR-001 Spark or not, ADR-002 table layout, ADR-003 duplicates and corrections,
ADR-004 uneven work, ADR-005 Spark settings); `runtime_report.md` for the measurements behind
them; then the improvement, the runbook and the post-mortems. All are Markdown; no tool is
needed to read them.

## Pipeline

One driver, four stages in order: events → order lines → Finance corrections → promotion
tables. Each stage commits each table atomically, appends `started` and `succeeded` (or
`failed`) rows to `lake.ops.run_log`, and checks that every raw row in scope is in a
curated table or in `lake.curated.quarantine` with a reason; a failed check stops the run
with a non-zero exit code. Re-running the same command is the recovery.

```bash
./scripts/submit.sh jobs/run_pipeline.py --full                  # whole history (about 17 min)
./scripts/submit.sh jobs/run_pipeline.py --month 2026-03         # one month (about 2.5 min)
./scripts/submit.sh jobs/run_pipeline.py --month 2026-03 --stages events
```

| Table | What it holds |
|---|---|
| `lake.curated.events` | Every shopper event once, both platforms in one schema, partitioned by month of `event_ts` |
| `lake.curated.order_lines` | Every order line once (latest export), clock fix applied (`order_ts_corrected`), Finance's corrected discount (`discount_ghs`; exported value in `discount_exported_ghs`, `corrected_on`, `correction_reason`) |
| `lake.curated.quarantine` | Every row not curated, with `source_table`, `reason` and the raw row as JSON |
| `lake.curated.promotion_windows` | Each promotion's window and its 4 comparison windows, with measures and why a window was dropped |
| `lake.curated.promotion_performance` | One row per promotion: ratios to the median comparison window, baseline status, provisional flag, note |
| `lake.curated.promotion_scorecard` | One row per promotion for Nana: extra net revenue, discount given, verdict, confidence (written by `jobs/scorecard.py`, not by the pipeline) |
| `lake.ops.run_log` | One row per stage start and end, with counts and snapshot ids |
| `lake.config.*` | Event type map, bulk buyers, data gaps (seeded by the pipeline) |

## Tests and checks

```bash
./scripts/month_vs_full.sh 2026-03 2025-07     # straight after a full rebuild (or KEEP_FULL=1): one month equals the full rebuild, no other month touched
./scripts/submit.sh tests/mid_lab_checks.py before-mid-lab-change   # the mid-lab change checks
```

## Table maintenance, rollback, mid-lab change

```bash
./scripts/submit.sh jobs/maintenance.py --report-only   # snapshots, files, sizes per table
./scripts/submit.sh jobs/maintenance.py                 # tag, compact, expire (> 24 h, keep 5), orphan dry run
./scripts/submit.sh jobs/maintenance.py --delete-orphans  # the same, then deletes orphans older than 72 h (--orphans-older-than-hours, at least 24)
./scripts/submit.sh jobs/rollback.py lake.curated.order_lines             # list snapshots
./scripts/submit.sh jobs/rollback.py lake.curated.order_lines <snapshot>  # roll back (metadata only)
./scripts/submit.sh jobs/mid_lab_change.py              # correction_reason column, partition target (idempotent)
./scripts/submit.sh jobs/scorecard.py                   # the promotion scorecard (after the pipeline)
./scripts/sql.sh "SELECT * FROM lake.ops.run_log ORDER BY logged_at DESC LIMIT 8"   # one SQL statement by hand
```

Snapshots cited by evidence are tagged from `work/evidence/snapshot_tags.json`, so expiry keeps
them. Orphan clean-up refuses windows under 24 h.

## Measurements

```bash
./scripts/final_timings.sh                              # 1 cold + 3 warm full rebuilds, 3 warm month runs
./scripts/dc.sh exec -T spark python /home/jovyan/work/tools/generate_x3.py /home/jovyan/data/history_x3   # the 3x history (about 16 min)
./scripts/x3_run.sh [all|month]                         # 3x full rebuild + month run, in a separate warehouse_x3
python work/tools/stage_report.py <app-id>              # stages, tasks, shuffle, spill, skew from the history server
./scripts/submit.sh tuning/layout_experiment.py         # order_lines by month vs by day, Adwoa's queries
./scripts/submit.sh tuning/compression_experiment.py > work/evidence/layout/compression.txt   # zstd, snappy, gzip, none
./scripts/dc.sh --profile baseline run --rm -T --entrypoint python pandas \
    /home/jovyan/work/baseline/single_machine_windows.py --data /home/jovyan/data/history \
    --spark-windows /home/jovyan/work/evidence/baseline/spark_windows.csv [--copies 3]
```

The history server: `./scripts/dc.sh --profile history up -d spark-history`, then
`http://localhost:18080`.

## Layout

| Path | What it holds |
|---|---|
| `resources/` | The provided bundle, unmodified (compose file, Spark defaults, generator, Adwoa's script) |
| `docker/` | The Spark 4.1.3 image and the compose override (which also mounts the lake volume read-only in the `pandas` service, for the baseline subsets) |
| `scripts/setup_env.sh` | Creates `.env` from `.env.example` |
| `scripts/dc.sh` | Docker Compose wrapper |
| `scripts/submit.sh` | `spark-submit` a script under `work/` inside the container, with `work/jobs` on `PYTHONPATH` |
| `scripts/sql.sh` | Runs one SQL statement against `lake` in the container (the runbook's checks) |
| `scripts/stop_rehearsal.sh` | Stops a month run part-way and checks the recovery (rehearsal for the drills) |
| `scripts/baseline.sh` | Runs the analyst's Pandas script under the laptop limits and records exit code, time and peak memory |
| `data_findings.md` | Data diagnosis: findings, reconciliation, what looked wrong but is fine |
| `work/` | Mounted in the container as `/home/jovyan/work` |
| `work/jobs/kloudkart/session.py` | The one SparkSession builder every job uses |
| `work/jobs/kloudkart/sources.py` | Schema contracts per export version, the file-to-contract check, explicit-schema readers |
| `work/diagnosis/inventory_exports.py` | Read-only inventory of an export folder: file counts, folder layout, every distinct Parquet schema |
| `work/diagnosis/diagnose.py` | Read-only data checks D01–D72 as Spark SQL |
| `work/baseline/make_subsets.py` | Builds first-N-months and first-N-days subsets of the history for the Pandas baseline |
| `work/baseline/single_machine_windows.py` | The promotion event measures rewritten to fit the 2 GB laptop; checks every window against Spark |
| `work/baseline/export_spark_windows.py` | Spark's window measures as CSV, for that check |
| `work/jobs/run_pipeline.py` | The pipeline driver (`--full`, `--month`, `--stages`) |
| `work/jobs/kloudkart/events.py`, `orders.py`, `corrections.py`, `promotions.py` | The four stages |
| `work/jobs/kloudkart/tables.py` | Every table's DDL, added columns, partition target, write order, seeds, current snapshot id |
| `work/jobs/kloudkart/runlog.py` | Writes `lake.ops.run_log` |
| `work/jobs/maintenance.py` | Table maintenance: tag, compact, expire, orphans |
| `work/jobs/rollback.py` | List a table's snapshots; roll back to one |
| `work/jobs/mid_lab_change.py` | Applies the mid-lab change request; proves it is metadata only |
| `work/jobs/scorecard.py` | The promotion scorecard (the improvement) |
| `work/tests/month_vs_full.py`, `scripts/month_vs_full.sh` | Single-month vs full-rebuild test |
| `work/tests/mid_lab_checks.py` | The four checks after the mid-lab change |
| `work/tools/stage_report.py` | Stage and task summary of one application from the history server |
| `work/tuning/` | Benchmarks and one-off checks used while tuning (each script's docstring says what it shows) |
| `scripts/final_timings.sh` | The final timings for `runtime_report.md` |
| `work/tools/generate_x3.py`, `scripts/x3_run.sh` | The 3x history (the shipped generator at scale 3.0) and the 3x timing runs, in a separate warehouse |
| `decisions/` | ADRs |
| `runtime_report.md` | Measurement report |
| `work/evidence/pipeline/` | Pipeline runs while building each stage |
| `work/evidence/tuning/log.md` | Every tuning attempt, kept or not, with before/after and evidence files |
| `work/evidence/tests/` | Month-vs-full test logs and the snapshot ids they compared |
| `work/evidence/maintenance/README.md` | What maintenance did, before and after |
| `work/evidence/mid_lab/README.md` | The mid-lab change: applied, checked, reverted to months |
| `work/evidence/layout/` | Month vs day layout and compression codec measurements |
| `work/evidence/final/` | Final cold and warm timings |
| `work/evidence/x3/` | The 3x generation log, run logs and stage reports |
| `work/evidence/drills/` | Stop rehearsals before the drills |
| `work/evidence/scorecard/` | The scorecard page and its run log |
| `improvement.md` | The improvement: what it fixes, how it was checked, time taken |
| `runbooks/recovery.md` | Recovery runbook |
| `work/evidence/snapshot_tags.json` | Snapshots kept by tag (cited by evidence) |
| `work/evidence/generation/` | Generator logs with timings (`dev.log`, `history.log`) |
| `work/evidence/diagnosis/inventory_*.txt` | Inventory of the dev copy and the full history |
| `work/evidence/diagnosis/checks_history.txt` | Checks D01–D48 on the full history |
| `work/evidence/diagnosis/checks_history_D49.txt` … `_D57_D58.txt` | Follow-up checks D49–D58 on the full history, one file per run |
| `work/evidence/diagnosis/checks_history_D59_D63.txt` | Effect of five findings on each promotion window and its comparison windows |
| `work/evidence/diagnosis/checks_history_D64_D65.txt` | The analyst's method vs the latest copy of each line; status changes between exports |
| `work/evidence/diagnosis/checks_history_D66_D68.txt` | FS2603A before/after Finance's corrections; the 5 unknown orders; re-sent events' effect on event ratios |
| `work/evidence/diagnosis/checks_history_D69.txt` | Orders without a purchase event (for the app-clock fallback rule) |
| `work/evidence/diagnosis/checks_history_D70_D71.txt`, `_D72.txt` | Pending share by revenue per window and per comparison baseline; event ids across platforms |
| `work/evidence/diagnosis/checks_dev.txt` | Checks D01–D48 on the dev copy |
| `work/evidence/diagnosis/checks_dev_run1_uncached.txt` | First dev run, before staging: every check re-read ~9,200 small files (per-check times kept as evidence) |
| `work/evidence/diagnosis/checks_history_run1_cache_spilled_stopped.txt` | First full run with a cache instead of staging: spilled to disk, stopped after D04 (evidence) |
| `work/evidence/baseline/summary.md` | Pandas baseline results: where it is killed, the largest scale that survives |
| `work/evidence/baseline/*.txt`, `*.csv` | One output file per baseline run; the report CSV of each run that finished |

The generated exports live in the Docker volume `kk05a_kk-data` and the Iceberg
warehouse in `kk05a_kk-lake`, not in this folder: bind mounts are slow for thousands
of small files on Windows and would distort timings.

---
AI use: Claude helped write and debug the pipeline code, built the measurement scripts and ran the measurements, drafted documents from my evidence, and reviewed my reasoning; the decisions are mine (details in each ADR's AI-use line).
