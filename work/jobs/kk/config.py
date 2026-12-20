"""Kloud Kart Module 5A: shared configuration for the gate, the pipeline, the launcher and maintenance.

One place for paths, names and run settings, so every job agrees on them.

Rules:
- Reads only the environment variables named in ALLOWED_ENV. It never reads the Jupyter
  token or any other secret, and never prints the environment.
- Fails loudly (ConfigError) instead of guessing when a required value is missing.
"""

import os
from pathlib import Path


class ConfigError(RuntimeError):
    """A required setting is missing or invalid."""


# The only environment variables this project's jobs may read.
ALLOWED_ENV = ("COHORT", "KK_DATA_ROOT", "KK_RUN_ID", "KK_RUN_TOKEN", "KK_LAUNCH_ORIGIN")

# Inside the spark container (see docker-compose.yml volumes).
DATA_ROOT = Path(os.environ.get("KK_DATA_ROOT", "/home/jovyan/data"))  # kk-data volume: raw exports
DATASETS = ("dev", "history", "scale2", "scale3")  # generator --out folders
DATASET_DIRS = {
    "dev": "dev",
    "history": "history",
    "scale2": "scale2/history",
    "scale3": "scale3/history",  # triple volume, made by experiments/make_triple_volume.py (2026-12-20)
}  # scale2: --scale 2 copy of the history, for the volume test only (2026-12-16)
WORK_DIR = Path("/home/jovyan/work")  # bind mount (OneDrive folder)
EVIDENCE_DIR = WORK_DIR / "evidence"

# Iceberg (configured in spark-defaults.conf; kk/spark.py verifies it).
CATALOG = "lake"
CATALOG_TYPE = "hadoop"
WAREHOUSE = "/home/jovyan/lake/warehouse"
NAMESPACE = "kk"  # lake.kk: the curated tables
NAMESPACES_ALLOWED = ("kk", "probe")  # pipeline --namespace: probe is for tests only

# Reference tables: curated table name -> raw file, relative to the dataset root.
REFERENCE_FILES = {
    "products": "reference/products.parquet",
    "promotions": "reference/promotions.csv",
    "correction_list": "corrections/finance_corrections.csv",
}
PROMO_TIMEZONE = "Africa/Accra"  # marketing's calendar is in local time (UTC+0, no DST; F-06)
PROMO_DATETIME_FORMAT = (
    "yyyy-MM-dd HH:mm"  # profile_reference_dev_output.txt M7; same format the gate checks ("%Y-%m-%d %H:%M")
)

# Orders (ADR-001; data_findings.md F-02, F-05, F-08). Named run parameters (P5): recorded on every snapshot.
CLOCK_CORRECTION_DEFAULT = "on"  # Q14 working assumption; --clock-correction off disables it
CLOCK_WINDOW_START = "2025-03-01 00:00:00"  # app lines with recorded order_ts in [START, END) get -1 hour (F-08)
CLOCK_WINDOW_END = "2026-05-01 00:00:00"
CLOCK_SHIFT_HOURS = 1
CLOCK_GUARD_HOURS = 1  # app lines in [START, START+1h) stop the run; [END, END+1h): see below
# The END guard hour. At full scale 118 app lines are stamped
# [END, END+1h); the shop's own exports filed them by true time. A line whose guard-hour copies are all in the
# export covering April is corrected (-1 h, into 30 April); all in the export covering May: left as recorded.
# Any other export, or both, stops the run. The START guard hour and every other rule are unchanged.
CLOCK_END_GUARD_EXPORT_BEFORE = "2026-05-02"  # export covering April 2026 -> correct
CLOCK_END_GUARD_EXPORT_AFTER = "2026-06-02"  # export covering May 2026 -> leave as recorded
ORDERS_V1_LAST_EXPORT = "2025-07-02"  # int64 customer_id files must be dated on or before this (F-05)
ORDERS_V2_FIRST_EXPORT = "2025-08-02"  # string customer_id files on or after this; any file between stops
ORDER_STATUSES = (
    "pending",
    "delivered",
    "cancelled",
    "returned",
)  # profile_dev_output.txt O4i; allowed change: pending -> other

# Promotion performance (ADR-003)
NON_PROMOTION_CODES = ("FREEGIFT",)  # a code on order lines that is not a calendar promotion (zero discount)
BASELINE_DAYS = 4  # ADR-003: a lift is computed only with exactly this many baseline days
BASELINE_MAX_WEEKS = 8  # search 1..8 weeks before and after the promotion, alternating
BASELINE_EXCLUDED_DATES = (
    "2025-07-12",
    "2025-07-13",
)  # no orders, almost no clickstream (consistent with the migration cut-over)

# Month reprocessing (ADR-002, section C-2)
MONTH_LATE_MARGIN_DAYS = (
    7  # new-layout ingest folders read up to 7 days after the month (observed lag <= 3 d; re-send 6 d)
)

# Pipeline exit codes (jobs/pipeline.py). Not launcher-reserved, so the launcher passes them through.
# A gate result other than PASS is returned as the gate's own code (FAIL 10, VALUE_ISSUES 20, ERROR 3).
EXIT_DATA_CHECK = 11  # a data check failed (duplicate key, unparseable value, missing reference, ...)
EXIT_TABLE_SCHEMA = 12  # an existing Iceberg table's schema differs from the declared one

# Single-writer lock (ADR-002; improvement.md). Never delete this file: a writer that
# locked a recreated file would not see the old holder. Its CONTENTS are a clue only, never proof.
LOCK_PATH = Path("/home/jovyan/lake/locks/kk_writer.lock")

# Launcher (jobs/launch.py). Run records and job logs: runtime data in the kk-lake volume,
# outside the warehouse (orphan-file clean-up never sees them), not project files.
LOG_DIR = Path("/home/jovyan/lake/logs")
ENV_RUN_ID = "KK_RUN_ID"  # set by the launcher for the job it starts
ENV_RUN_TOKEN = "KK_RUN_TOKEN"  # one-time token; also written to the lock file (operational safeguard only)
STOP_GRACE_SECONDS = 30  # TERM -> wait this long -> KILL (launcher signals, --stop)
LEFTOVER_GRACE_SECONDS = 10  # after the JVM exits: how long leftover job processes may linger

# Launcher and self-check exit codes (sysexits-style, chosen not to clash with Python's 1 and 2).
EXIT_OK = 0
EXIT_USAGE = 64  # wrong command line
EXIT_LAUNCHER_ERROR = 70  # the launcher itself failed
EXIT_BUSY = 75  # another writer holds the lock: exit, never wait
EXIT_SELF_CHECK = 77  # a write job was not started by the launcher: refused before Spark starts
EXIT_STOP_REFUSED = 78  # --stop could not verify the target and signalled nothing
EXIT_JOB_RESERVED_CODE = 71  # the job failed with a code that collides with a reserved one (see below)
# Stopped on request: 128 + the signal the LAUNCHER received (SIGHUP 129, SIGINT 130, SIGTERM 143).
# A job's own code is passed through UNLESS it is in RESERVED_JOB_CODES; then the launcher returns 71, so a
# caller can trust the launcher's own codes. The job's original code is ALWAYS kept as `job_exit_code` in the
# run record and in the RELEASED line. A job that died from signal n gives 128 + n.
RESERVED_JOB_CODES = frozenset(
    {
        EXIT_USAGE,
        EXIT_LAUNCHER_ERROR,
        EXIT_JOB_RESERVED_CODE,
        EXIT_BUSY,
        EXIT_SELF_CHECK,
        EXIT_STOP_REFUSED,
        129,
        130,
        143,
    }
)

SESSION_TIMEZONE = "UTC"  # all timestamps in UTC (F-06)

# Raw-data manifests (SHA-256 of every raw file, recorded at generation time).
MANIFESTS = {
    "dev": EVIDENCE_DIR / "raw_dev_sha256.txt",
    "history": EVIDENCE_DIR / "raw_history_sha256.txt",  # full history, cohort_1, generated 2026-12-15
    "scale2": EVIDENCE_DIR / "raw_scale2_sha256.txt",
    "scale3": EVIDENCE_DIR / "raw_scale3_sha256.txt",  # cohort_1 at --scale 3
}  # volume test: cohort_1 at --scale 2, generated 2026-12-16


def dataset_root(dataset: str) -> Path:
    """Folder holding one generated dataset, e.g. /home/jovyan/data/dev."""
    if dataset not in DATASETS:
        raise ConfigError(f"unknown dataset {dataset!r}; expected one of {DATASETS}")
    return DATA_ROOT / DATASET_DIRS[dataset]


def cohort(required: bool = True) -> str:
    """The cohort name that seeds the generator (from .env via docker compose)."""
    value = os.environ.get("COHORT", "").strip()
    if required and not value:
        raise ConfigError("COHORT is not set in the container environment (check .env / docker compose)")
    return value
