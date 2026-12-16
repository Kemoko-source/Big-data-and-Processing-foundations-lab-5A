# ADR-005: Keep driver memory at 4g and event logging on; the other settings only wire in Iceberg or repeat a default

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Kemoko

## Context

The brief pins the Spark container (4 CPU, 6 GB, no swap) and requires an ADR for any
changed Spark setting. `resources/spark-defaults.conf`, mounted at
`/usr/local/spark/conf/spark-defaults.conf`, sets:

| Setting | Value | Spark 4.1.3 default | Purpose |
|---|---|---|---|
| `spark.driver.memory` | 4g | 1g | In local mode the driver JVM runs every task, so this is the memory for all of Spark's work in the 6 GB container |
| `spark.eventLog.enabled`, `spark.eventLog.dir` | true, `/home/jovyan/lake/spark-events` | false | Keeps each run's stages for the history server (evidence for every timing) |
| `spark.ui.port` | 4040 | 4040 | Same as the default |
| `spark.jars`, `spark.sql.extensions`, `spark.sql.catalog.lake*` | Iceberg runtime 1.11.0, SQL extensions, hadoop catalog `lake` | none | Iceberg itself |

Defaults: Spark 4.1.3 configuration page, `/docs/4.1.3/configuration.html`.

Set per session in code (`work/jobs/kloudkart/session.py`): master `local[4]`,
`spark.sql.session.timeZone` UTC.

Measured with these settings: every timing in `work/evidence/tuning/log.md`; the full
rebuild spills (events final sort: 33,600 MiB in memory, 7,865 MiB to disk, stage 30 of
`a6_hash_full_stages.txt`). Not measured: any run with `spark.driver.memory` at 1g or at
another value; no record of why 4g was chosen over, say, 5g in a 6 GB container.

Container memory, read from the Spark container's cgroup on 16 Dec (container running since
14 Dec 11:21 UTC): `memory.events` shows `oom_kill 0`, so no run has been killed at 4g.
`memory.peak` is 6 GiB, the limit, but it counts the file cache, which Linux frees under
pressure (`max 2,386,530` reclaim events); it does not show the JVM's own peak, which was
not measured. Event logs: 139 MiB in 152 logs; lake volume 1,007 GB, 38 GB used, 919 GB
free.

Table properties set by the pipeline (Iceberg, not Spark settings; ADR-002):
`write.distribution-mode=hash` and a write sort order on `events` and `order_lines`.

## Decision

- Two Spark settings differ from their defaults, and both stay:
  - `spark.driver.memory=4g`, because in local mode the driver runs every task;
  - event logging, because every timing in these ADRs comes from it.
- The rest either wires in Iceberg or repeats a default (`spark.ui.port`).
- 4g is a chosen value, not a tuned one: no other value was measured. I am not changing it
  without a measured run, and the first run to make is at 3x, where spill grows.

## Alternatives considered

### Alternative A: Spark's default driver memory (1g)

- **How it would work:** remove the line. Not measured.
- **Why it is attractive:**
  - One less changed setting to justify and maintain.
- **Why rejected:**
  - In local mode the driver JVM runs all 4 tasks at once. With Spark's default memory
    split, 1g leaves about 430 MiB for execution and storage across all of them, against
    about 2,280 MiB with 4g (calculated from Spark's defaults of 300 MiB reserved and a 0.6
    fraction; not measured).
  - The full rebuild already spills 7,865 MiB to disk with 4g. With a quarter of the heap,
    spill would grow and the run could fail with an out-of-memory error. Not measured.
  - It would leave about 5 GB of the 6 GB container unused.

### Alternative B: more driver memory (5g of the 6 GB container)

- **How it would work:** less room for the PySpark driver process and the OS in the
  container. Not measured.
- **Why it is attractive:**
  - More execution memory, about 2,890 MiB against 2,280 MiB (calculated, not measured), so
    stage 30 might spill less.
- **Why rejected:**
  - The container has no swap. The JVM uses memory beyond its heap (metadata, threads,
    native buffers for Parquet and compression), and the PySpark driver process and the OS
    need room too. If the total passes 6 GB, the container kills the run (exit 137), which
    loses the run instead of slowing it.
  - Spill costs time, not correctness, and both runtime targets are met with 4g today.
  - 4g is measured to fit: the container has had no kill since it started on 14 Dec
    (`oom_kill 0`), across every full rebuild, month run and test. The 2 GB left over is
    less than it looks, because the JVM's memory outside the heap uses part of it, so 5g
    has not been shown to fit.
  - It is worth measuring if a 3x full rebuild misses its target.

### Alternative C: no event logs

- **How it would work:** the Spark UI only while a job runs; no history server.
- **Why it is attractive:**
  - No disk used for logs on the lake volume, and one less setting to justify.
- **Why rejected:**
  - Every timing in these ADRs comes from the history server through
    `work/tools/stage_report.py`. Without event logs, a run's stages and task times are
    gone as soon as it ends.
  - The open checks depend on it, such as the stage-27 task list in ADR-004.

## Consequences

- **What this buys:**
  - Enough driver memory for local mode: both runtime targets are met with these settings.
  - A record of every run's stages and task times, so each timing claim can be checked
    after the fact.
- **What this costs:**
  - The full rebuild still spills: 33,600 MiB in memory and 7,865 MiB to disk in stage 30
    (and 3,344 / 652 MiB in stage 7). That costs time, not correctness.
  - 4g has no recorded reason over another value, so a reviewer has to take it as chosen,
    not tuned.
  - Event logs take space on the lake volume and grow with every run: 139 MiB across 152
    logs so far, about 1 MiB a run.
- **What it costs the client if I am wrong:**
  - If 4g is too low, runs are slower than they need to be, and the full rebuild has about
    3 min to spare at the median (ADR-001).
  - If the total memory in the container is too high, a run is killed (exit 137) and has to
    be re-run. That delays the answer rather than corrupting it.
- **What would make me revisit this:**
  - Any exit 137 in the Spark container (`oom_kill 0` since 14 Dec).
  - A full rebuild over 2 hours (ADR-001's proposed target at 3x; Nana to agree) with
    spill growing.
  - A Spark upgrade that changes the defaults these values are compared against.

## What this survives

- **3x volume:**
  - Measured at 3x (one run, 16 Dec): my spill estimate held. The events sort and write
    (stage 33 at 3x; stage 30 today) spilled 23,686 MiB to disk against my estimate of
    about 23,600 MiB, and 102,560 MiB in memory (`work/evidence/x3/full_x3_stages.txt`).
  - The time did not follow the spill: the full rebuild took 94.1 min, not the about 51 min
    estimated. Each task in that stage ran about 2.5x slower than today's (median 105.7 s
    against 41.5 s) with the container at its 6 GiB limit. Per-task spill is the same at
    1x and 3x (1,120 against 1,152 MiB in memory, 262 against 266 MiB to disk), so this
    points at the operating system having little file cache left for spill and shuffle
    files, and more of that work going to disk (an inference, not proven).
  - What the 3x run decided about driver memory: 4g stays. Nothing was killed (`oom_kill
    0`), but the container was already at its limit (about 4.0 GiB process memory, 1.9 GiB
    reclaimable cache), so 5g risks exit 137 for a gain the evidence does not show, and a
    bigger driver would take away even more of the file cache the inference above points
    at. The 3x answer is proposed targets for Nana with a cluster as the fallback, not a
    larger driver (ADR-001).
- **A drill that kills the job:**
  - These settings do not make recovery possible; the pipeline's atomic commits do. A
    stopped write leaves the previous snapshot, and rerunning the same command recovers.
  - The event log of a killed run is left incomplete, so the history server shows the run
    as unfinished, with its stages up to the kill.
  - [TODO: add the drill result once it has run.]
- **Event logs filling the lake volume over time:**
  - It survives easily: 139 MiB across 152 logs is about 1 MiB a run, against 919 GB free
    on the lake volume (38 GB used of 1,007 GB). At that rate it would take hundreds of
    thousands of runs to fill it.
  - Nobody cleans them up today. The history server can (`spark.history.fs.cleaner.enabled`,
    default false), but it is not turned on. Turning it on would be a changed setting and
    needs this ADR updated.

---
AI use: The decisions, reasoning and evidence are mine. Claude drafted the Context section and the "How it would work" lines from my evidence files; a separate Claude session rewrote my reasoning in plainer language, and Claude reviewed the result and argued against weak points, which I revised.
