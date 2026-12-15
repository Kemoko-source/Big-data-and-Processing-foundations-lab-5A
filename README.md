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

## Layout

| Path | What it holds |
|---|---|
| `resources/` | The provided bundle, unmodified (compose file, Spark defaults, generator, Adwoa's script) |
| `docker/` | The Spark 4.1.3 image and the compose override (which also mounts the lake volume read-only in the `pandas` service, for the baseline subsets) |
| `scripts/setup_env.sh` | Creates `.env` from `.env.example` |
| `scripts/dc.sh` | Docker Compose wrapper |
| `scripts/submit.sh` | `spark-submit` a script under `work/` inside the container, with `work/jobs` on `PYTHONPATH` |
| `scripts/baseline.sh` | Runs the analyst's Pandas script under the laptop limits and records exit code, time and peak memory |
| `data_findings.md` | Data diagnosis: findings, reconciliation, what looked wrong but is fine (draft) |
| `work/` | Mounted in the container as `/home/jovyan/work` |
| `work/jobs/kloudkart/session.py` | The one SparkSession builder every job uses |
| `work/jobs/kloudkart/sources.py` | Schema contracts per export version, the file-to-contract check, explicit-schema readers |
| `work/diagnosis/inventory_exports.py` | Read-only inventory of an export folder: file counts, folder layout, every distinct Parquet schema |
| `work/diagnosis/diagnose.py` | Read-only data checks D01–D72 as Spark SQL |
| `work/baseline/make_subsets.py` | Builds first-N-months and first-N-days subsets of the history for the Pandas baseline |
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
