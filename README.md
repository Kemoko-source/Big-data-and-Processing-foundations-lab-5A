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

## Layout

| Path | What it holds |
|---|---|
| `resources/` | The provided bundle, unmodified (compose file, Spark defaults, generator, Adwoa's script) |
| `docker/` | The Spark 4.1.3 image and the compose override |
| `scripts/setup_env.sh` | Creates `.env` from `.env.example` |
| `scripts/dc.sh` | Docker Compose wrapper |
| `work/` | Mounted in the container as `/home/jovyan/work` |
| `work/diagnosis/inventory_exports.py` | Read-only inventory of an export folder: file counts, folder layout, every distinct Parquet schema |
| `work/evidence/generation/` | Generator logs with timings (`dev.log`, `history.log`) |
| `work/evidence/diagnosis/` | Inventory output for the dev copy and the full history |

The generated exports live in the Docker volume `kk05a_kk-data` and the Iceberg
warehouse in `kk05a_kk-lake`, not in this folder: bind mounts are slow for thousands
of small files on Windows and would distort timings.
