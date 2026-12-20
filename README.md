# Two Years of Kloud Kart History

Kloud Kart's marketing lead, Nana, needs to know what two years of promotions actually did. The analyst's Pandas
report dies on a laptop long before it answers. This project rebuilds the full history (113 M raw rows: clickstream,
order exports, the product catalogue, the promotion calendar and Finance's corrections) into curated Apache Iceberg
tables with Spark, on one ordinary machine, and measures each promotion against comparable ordinary days.

Course: AmaliTech Data Engineering, Module 5A (Historical Data Engineering).

## What is in this repository

The supplied course files sit at the top level, unchanged; the work is in `work/`.

| Path | What it is |
|---|---|
| `docker-compose.yml`, `spark-defaults.conf` | The pinned environment: Spark 4.1.2 (4 CPU / 6 GB), Iceberg 1.11.0, the 2 GB Pandas "laptop" |
| `.env.example` | The variables to copy into your own `.env` |
| `generate_history.py`, `analyst_promo_report.py` | The supplied generator and the analyst's original Pandas script |
| `work/jobs/` | The pipeline: `pipeline.py` (all stages and single-month reprocessing), `launch.py` (single-writer launcher), `check_raw_schemas.py` (raw-schema gate), `maintain.py` (table maintenance), `kk/` (configuration, declared schemas, Spark helpers) |
| `work/data_findings.md` | Every data problem found, quantified and reconciled, and what the pipeline does about it |
| `work/runtime_report.md` | Pandas vs Spark measurements, tuning experiments, the 20-minute and 3-minute targets |
| `work/decisions/` | Six Architecture Decision Records (ADR-001 to ADR-006) |
| `work/postmortems/` | Post-mortems of two rehearsed incidents (killed rebuild; changed column), labelled as rehearsals |
| `work/runbooks/recovery.md` | How to tell whether a run finished, recover a failed one, re-run one month, roll a table back |
| `work/client_memo.md` | One-page memo for Nana: what the promotions did |
| `work/improvement.md` | The one improvement: the single-writer launcher |
| `work/evidence/` | Raw-file checksum lists and the output of every test and measurement cited in the documents |
| `work/experiments/` | One-off scripts: profiling and probes used to test ideas before building; not part of the pipeline |
| `work/tests/` | Tests of the checks and of the transforms, on hand-made rows |

## How to run

You need Docker Desktop (or Docker Engine with Compose v2), about 8 GB of free RAM and at least 12 GB of free disk for
the image and the history; the curated tables need more (about 30 GB was in use after many test runs).
The commands below are for a bash shell (Git Bash on Windows).

**1. Start the environment**

```bash
export MSYS_NO_PATHCONV=1      # Git Bash on Windows: keeps container paths unchanged (harmless elsewhere)
cp .env.example .env            # set your own JUPYTER_TOKEN; .env is never committed
docker compose up -d            # the first start downloads the image and the Iceberg jar
docker compose ps               # spark should be running
```

JupyterLab is at `http://localhost:8888/lab?token=<your JUPYTER_TOKEN>`; the Spark UI is at `http://localhost:4040`
while a session runs. The container limits are pinned so that measurements are comparable: don't change them.

**2. Generate the history** (the same cohort and scale always give the same data; the output folder must be empty)

```bash
# a small development copy (a few minutes)
docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/dev --scale 0.02'
# the full two-year history
docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/history'
```

**3. Build the curated tables, reprocess one month, check a run**

```bash
docker compose exec spark python /home/jovyan/work/jobs/launch.py /home/jovyan/work/jobs/pipeline.py --stage all --dataset history
docker compose exec spark python /home/jovyan/work/jobs/launch.py /home/jovyan/work/jobs/pipeline.py --month 2025-12 --dataset history
docker compose exec spark python /home/jovyan/work/jobs/launch.py --status
```

A month or single-stage run must use the **same `--dataset`** as the last full build: anything else is refused (exit 11)
before any table is changed. If a full rebuild from another dataset failed partway, these runs are refused until a full
rebuild succeeds.

Every job that writes runs through `launch.py`, which holds a single-writer lock. Every raw file is checked against
its checksum list and its declared format before Spark reads it; any mismatch stops the run with nothing written.
The full run order is in `work/runtime_report.md` ("How to reproduce").

**Repeat the triple-volume test** (optional; over an hour, and it is expected to end out of memory, exit 137). The
supplied generator stops at double, so a script runs a temporary copy of it with that limit raised. Allow at least 40 GB
of free disk (the data takes 6 GB, and its tables reached 30 GB). It writes only to the test namespace `lake.probe`.

```bash
docker compose exec spark python /home/jovyan/work/experiments/make_triple_volume.py
docker compose exec spark python /home/jovyan/work/jobs/launch.py /home/jovyan/work/jobs/pipeline.py --stage all --dataset scale3 --namespace probe
```

**4. Look at finished jobs, run the Pandas baseline, stop**

```bash
docker compose --profile history up -d spark-history    # finished jobs at http://localhost:18080
docker compose --profile baseline run --rm pandas       # exit 137 = killed for running out of memory
docker compose down                                     # stops everything and keeps the data and tables
```

`docker compose down -v` also **deletes** the generated data and the curated tables.

| In the container | Stored in | What is there |
|---|---|---|
| `/home/jovyan/work` | `./work` | code, decision records and reports |
| `/home/jovyan/data` | Docker volume `kk-data` | the generated exports (never changed) |
| `/home/jovyan/lake` | Docker volume `kk-lake` | the Iceberg catalog `lake` and the Spark event logs |

**Cohort.** This project was built and checked with `COHORT=cohort_1`, the value in `.env.example`. The raw-file
checksum lists in `work/evidence/` belong to that cohort, so the pipeline stops (exit 10) on data from any other.

## Dependencies

Nothing to install beyond Docker: every job runs in the pinned image `quay.io/jupyter/pyspark-notebook:2026-07-13`
(Spark 4.1.2, Java 21, with its Python, PyArrow and Pandas). The Iceberg runtime 1.11.0 is downloaded once on first
start and its checksum is verified.

## Tests and formatting

```bash
docker compose exec spark spark-submit /home/jovyan/work/tests/test_pipeline.py -v
```

One group needs no Spark: month boundaries, raw values and columns, how a dead run is classified or flagged, and the
dataset guard. The other runs the pipeline's own transforms on a few hand-made raw rows (duplicates, the app clock correction,
latest-copy-wins, Finance's corrections, promotion baseline and lift, pinned report reads) in a temporary catalog, so the curated tables are
never touched. It takes about a minute.

Python is formatted in the style of `ruff format --line-length 120`; Ruff is not part of the pinned image.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Success |
| 10 | Raw files fail the gate: missing, unlisted, wrong format or no checksum list |
| 11 / 12 | A data check failed / an existing table's schema differs from the declared one |
| 64 / 70 / 71 | Wrong command line / the launcher failed / the job ended with a code the launcher reserves |
| 75 / 77 / 78 | Another writer holds the lock / job not started by the launcher / `--stop` refused |

`check_raw_schemas.py` run on its own also returns 20 (values that do not parse) and 3 (it could not run).

## Finding your way in the documents

- **Order of reading:** `work/client_memo.md`, `work/data_findings.md`, `work/decisions/`, `work/runtime_report.md`,
  `work/runbooks/recovery.md`.
- **`work/evidence/`** holds saved output. `taskNN_output.txt` is numbered in the order the work was done (5x
  foundations, 6x corrections, 7x promotions, 8x single-month runs, 9x full history and performance; `task96` is the
  latest, divided into numbered sections). Saved output is kept as printed, so some of it names scripts at their earlier
  paths (`evidence/` or `notebooks/`); those files now say so in their first lines.
- **Labels** such as "Step C", "T2", "K1" or "V8" name a step or test case; the file cited beside them defines it.

## Results in brief

- **Pandas baseline:** out of memory from 22 days of history upward; the largest window it survives is 21 days.
- **Spark full rebuild:** 23–30 minutes for the whole history in four runs of the latest code on this laptop (median
  29; 29–36 before a tuning change). The target of under 20 minutes is **not met**; the reasons are in
  `runtime_report.md`.
- **One month reprocessed:** 7–9 minutes (10–13 before). The target of 3 minutes is **not met**.
- **Volume:** double today's volume rebuilt in 70 minutes; at triple, the run ran out of memory in its last step.
- **Data:** duplicated exports, a re-sent clickstream file, a one-hour app clock error, changed formats and Finance's
  corrections are each detected, handled and reconciled; see `data_findings.md`.
- **Promotions:** measured against the four nearest same-weekday ordinary days; revenue lift is not profit (no cost data).

## Status

The written deliverables are complete except the post-mortems of the instructor's two incident drills, which have not
been run yet. The two files in `work/postmortems/` are **rehearsals**, not the drills.
