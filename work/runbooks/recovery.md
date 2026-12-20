# Recovery runbook — Kloud Kart curated history (`lake.kk`)

For whoever is on call when a batch job fails. It covers four questions:
1. Did the run finish?
2. How do I recover from a failed run?
3. How do I re-run one month safely?
4. How do I roll a table back to a known-good version?

Plus what to do when a new export arrives with a changed column (drill 2).

**How to read the status labels.** Every procedure carries one:

| Label | Meaning |
|---|---|
| **VERIFIED** | Run and checked on this project; the evidence file is named |
| **VERIFIED (dev scale)** | Run and checked on the 2 % development copy only, not yet on the full history |
| **VERIFIED (test copy)** | Run and checked in `lake.probe`, the test namespace, not on `lake.kk` |
| **PROPOSED (not tested)** | Written from the design and the code, but never executed. Treat it with care, and record what happens when you use it |

Last reviewed: 2026-12-20 (a kill rehearsal, §1, §2 and §5, and the changed-column rehearsal, §6), against the code in `work/jobs/` and the evidence in `work/evidence/`.

**Since Step C (2026-12-16):** `events` is partitioned by day for new writes, while untouched older months stay in monthly files (ADR-004). A full rebuild rewrites every month by day. The pipeline stops with exit 12 if `events` is not on the daily layout, for example after rolling the table back to a version from before the change. To recover such a table, re-apply the change with the migration in `task93_output.txt` (Step C), or rebuild.

**Since the `rejected_rows` repair (2026-12-16):** `rejected_rows` is partitioned by `source` and `period_month` (ADR-004, ADR-002 C-3). The pipeline stops with exit 12 before writing if it is not, for example after rolling it back to a version from before `pre_rejected_partition_20261216`. See §3a.

---

## 0. Ground rules (read first)

- **Every write to `lake.kk` goes through the launcher.**
  ```
  python /home/jovyan/work/jobs/launch.py <job.py> [args]
  ```
  The launcher takes the single-writer lock. If another writer holds the lock, it **exits 75 at once and never waits**. A write job started without the launcher refuses with exit 77 before Spark starts. **VERIFIED** (`task52_output.txt`: S0–S12; S11: 10 rounds × 8 simultaneous launches gave exactly one owner each round).
- **The lock is advisory.** A notebook that builds its own Spark session can still write `lake.kk`. Don't do that.
- **Never delete or edit by hand:**
  - the lock file `/home/jovyan/lake/locks/kk_writer.lock`;
  - the launcher records in `/home/jovyan/lake/logs/`;
  - anything under `/home/jovyan/data/` (the raw exports are evidence).
- **Never run `docker compose down -v`.** It deletes the data and lake volumes.
- **Known-good versions are protected by tags.** No tag has an expiry age. The pipeline never deletes snapshots or files. Only the maintenance job (`maintain.py --apply`) does:
  - it expires untagged snapshots older than 7 days, keeping the newest 5;
  - it removes unreferenced files older than the orphan limit.

  Tagged versions are never expired. Tag a version before maintenance if it must stay reachable (§4, §5).
  - If a table fails its check after maintenance, the job stops with exit 11 and does not touch the tables after it (the log lists them). Investigate that table before running maintenance again. **VERIFIED (dev scale)** (`task96_output.txt` T5).

| Tag | Tables | What it marks |
|---|---|---|
| `history_build_20261216` | all 10 | **The verified full-history build** (run `r20261216T022519Z-055be7`). Reconciliation 9/9, fingerprints equal to the reference build. **VERIFIED** (`task92_output.txt`, transition section) |
| `dev_build_20261215` | all 10 | The last development build, kept for comparison |
| `pre_corrections_<run_id>` | `order_lines` | The table just before that run applied Finance's corrections (for the auditor's before/after) |
| `pre_step_c_20261216` | all 10 | Just before the mid-lab change (daily partitions for events; `correction_reason` on `order_lines`) |
| `pre_rejected_partition_20261216` | `rejected_rows` | Just before the migration to the partitioned layout (run `r20261216T100447Z-b29f16`, §3a). **Rolling back to it brings back the old single mixed file.** The table's partition spec is not rolled back, so the next run is expected to stop with exit 12 ("still in the old unpartitioned layout"). Not tested |

**Commands.** All commands run inside the `spark` container. From Git Bash on the host, in the project folder:
```bash
MSYS_NO_PATHCONV=1 docker compose exec spark python /home/jovyan/work/jobs/launch.py --status
```
**If that answers `service "spark" is not running`,** the container itself died. Start it with `docker compose up -d spark` (never `down -v`), then carry on. **VERIFIED (test copy)** (`task96_output.txt` §17).

Read-only SQL can be run from a JupyterLab notebook with a read-only session:
```python
import sys; sys.path.insert(0, "/home/jovyan/work/jobs")
from kk.spark import get_spark
spark = get_spark("oncall-read", write=False)
```

---

## 1. Did the run finish?

Check three places, in this order.

**1a. Is anything still running? (VERIFIED, `task52_output.txt` S7, S9, S10)**
```
python /home/jovyan/work/jobs/launch.py --status
```
It never takes the lock. It shows FREE or HELD and, if held, the run ID, the job, and whether the launcher and the job are still alive. A job whose launcher died still holds the lock through its Java process (S7). `--status` shows that case.

**1b. The launcher record: immediate and authoritative.** `/home/jovyan/lake/logs/<run_id>.json` (with the job's output in `<run_id>.log`).
- **Fields:** `state`, `exit_code`, `job_exit_code`, `outcome`, `start_utc`, `end_utc`.
- **Exit codes** (from `launch.py`):

| Code | Meaning |
|---|---|
| 0 | Succeeded |
| 2 | Bad command line in the job (for example a month that isn't `YYYY-MM`): nothing ran |
| 10 | Raw-schema gate failed: nothing written |
| 11 | A data check stopped the run (see the message) |
| 12 | An existing table's schema or layout differs from the declared one: nothing written to that table. For `rejected_rows` the message names the partition fields found, or the old-layout files left (§3a) |
| 52 | Spark ran out of memory (Java heap): the run failed. Each table is at its previous version or fully written by an earlier stage of the run (one commit per table); recover as in §2 |
| 64 | Usage error: nothing ran |
| 70 | Launcher error: check `--status` |
| 71 | The job failed with a reserved code: read `job_exit_code` |
| 75 | Busy: another writer holds the lock, nothing ran |
| 77 | Write job started without the launcher: refused |
| 78 | `--stop` refused: it could not prove the processes belong to that run, nothing signalled |
| 129 / 130 / 143 | Stopped on request (SIGHUP / SIGINT / SIGTERM) |
| 137 | Killed by SIGKILL |

**If the whole container died, the record is not authoritative.** It stays `"state": "running"` with no exit code, no end time, and no reason at the end of the log. `--status` shows **FREE** and lists it under `run records marked running`, with `job_alive: false` and `launcher_alive: false`. Treat that run as failed, and leave the record as it is. **VERIFIED (test copy)** (`task96_output.txt` §17).

**1c. The run log tables in Iceberg.** For pipeline runs, `lake.kk.pipeline_runs` holds one `started` row and one end row per run (`succeeded`, `failed`, `stopped` or `abandoned`), with the dataset, stage, month and table versions:
```sql
SELECT run_id, event, event_at, written_by, stage, mode, month, dataset, exit_code, outcome
FROM lake.kk.pipeline_runs ORDER BY event_at DESC LIMIT 20
```
- **A run is finished and good only when it has a `succeeded` row.** `succeeded` is written only after the read-back reconciliation balanced. **VERIFIED** (`task56_output.txt`).
- **A killed job cannot write its own `failed` row.** The next pipeline run in the same namespace back-fills it from the launcher record (`written_by = launcher_record`): as `failed` or `stopped`, or as `abandoned` when the record was left `running`. Until then, a failed run may show only `started`, so trust 1b over 1c for the most recent run. **VERIFIED** (`task56_output.txt`; `task93_output.txt`, the operator-stop correction; `task92_output.txt`: the out-of-memory run `…5c6dc5` was back-filled as `failed (job exit 52)`).
- **Balance check:** `lake.kk.reconciliation_log`, filtered on `run_id`, shows every equation and whether it balanced.

**Is it stuck?** Maximum run time (W1) = 3 × the longest measured run of that type (rule approved by the decision owner).
- **Full rebuild:** the longest full-history run on the current code is 2,155 s, so W1 ≈ **108 min** (older code before tuning ran up to 3,698 s, tuning Exp. 3 in `runtime_report.md`). A typical run took 28–36 min (`task93_output.txt`, `task94_output.txt`, `task95_output.txt`); after the orders-step change of 2026-12-19, 23.3, 30.2, 29.1 and 29.4 min (four runs; `task96_output.txt` §13, §17, §18 and §20). W1 is kept as set.
- **Month run:** the longest measured full-scale month run is 761 s, so W1 ≈ **38 min**. A typical run took 10.2–12.7 min (`task92_output.txt` Step A, `task94_output.txt`, `task96_output.txt` §10); after the orders-step change, 7.2, 8.5 and 7.5 min (three runs, §13, §20 and §22). W1 is kept as set.

Past W1, treat the job as stuck: §2c.

---

## 2. Recover from a failed run

**First, establish the state; never guess.**
1. `--status` must show FREE. If it shows HELD by a dead or stuck job, use §2c.
2. Read the launcher record and log (1b) for the reason.
3. Find which tables the failed run changed: compare each table's current version with the last good build.
   ```sql
   SELECT snapshot_id, committed_at, operation, summary['run_id'] AS run_id
   FROM lake.kk.events.snapshots ORDER BY committed_at DESC LIMIT 5
   -- the same for products, promotions, correction_list, order_line_exports,
   -- order_lines, rejected_rows, promotion_performance
   ```
   A table whose newest snapshot carries the failed run's `run_id` was changed by it.

**What a reader can see after a failure. (VERIFIED, `task52_output.txt` S12; `task92_output.txt`)**
- **Within one table there is never a half-written result.** Each table write is one atomic Iceberg commit. In 20 SIGKILLs at random points during commits, all 132 snapshots were complete and no referenced file was missing.
- **Across tables, a run that fails part-way can leave tables from different runs.** This really happened: the first full-history run ran out of memory after the order tables had committed, leaving `lake.kk` mixed. It was detected by comparing each table's run ID and dataset (above).
- **Rehearsed on the full history in `lake.probe` (`task96_output.txt` §17):** the container was killed while events were being written. `events` and `promotion_performance` kept their previous version. `products`, `promotions`, `order_line_exports`, `order_lines`, `correction_list` and `rejected_rows` (only its order rows) already carried the killed run's ID. The values were the same here only because the inputs had not changed.
- **A killed write leaves unreferenced files on disk.** S12 left 25. They are invisible to readers; orphan clean-up in the maintenance job removes them (§5).

**2a. Recover by re-running.**

| Failed run | Recovery | Status |
|---|---|---|
| Full rebuild (`--stage all`) | Re-run the same command. Every table is replaced in full, so the re-run is repeatable. Then verify (§2d) | **VERIFIED** (`task92_output.txt`: the mixed state was recovered by one full-history rebuild, then verified). Rehearsed again after a container kill: 30 min, every table equal to `lake.kk` (`task96_output.txt` §17, test copy) |
| Month run (`--month`) | Re-run the same month (§3) | **VERIFIED (dev scale)** (`task81_output.txt`: V8 a killed month run followed by a recovery run; a month left short by a failed run repaired by re-running it) |

Full rebuild command, about 25–35 min at full scale:
```
python /home/jovyan/work/jobs/launch.py /home/jovyan/work/jobs/pipeline.py --stage all --dataset history
```
**Always pass `--dataset history` for `lake.kk`.** The default is `dev`. A month or single-stage run with another dataset is refused (exit 11), and so is any such run after a full rebuild from another dataset failed partway. A **full** rebuild is not stopped: with the wrong `--dataset` it replaces the tables, so check the option before you run it. Before re-running, confirm the cause is fixed: a run that failed out of memory will fail again on the same code.

**2b. Recover by rolling back instead:** see §4.

**2c. A stuck or orphaned job. (VERIFIED, `task52_output.txt` S10/S10b; `task93_output.txt`)**
```
python /home/jovyan/work/jobs/launch.py --stop <run_id>         # dry run: shows what would be stopped
python /home/jovyan/work/jobs/launch.py --stop <run_id> --yes   # TERM, then KILL after 30 s
```
- `--stop` refuses (exit 78, nothing signalled) if it can't prove the processes belong to that run: unknown run, other boot, PID reuse, Jupyter's own processes.
- After a verified stop, the record says "stopped by operator" and the lock is free.
- Then recover with 2a or §4.

**2d. Verify after any recovery.** Before telling anyone the numbers are good:
- `pipeline_runs` has `succeeded` for the new run.
- `reconciliation_log` for that run: every equation balanced.
- Every data table's newest snapshot carries the new `run_id`.
- No table still shows the failed run's `run_id`.

For the full verification used on the transition (row counts per month against an independent count of the raw files, fingerprints against the reference build, and tag checks), see `task92_output.txt`.

---

## 3. Re-run one month safely

```
python /home/jovyan/work/jobs/launch.py /home/jovyan/work/jobs/pipeline.py --month 2025-12 --dataset history
```

**What the command guarantees, by design and code. (VERIFIED (dev scale), `task81_output.txt`)**
- **Before reading or writing**, it stops (exit 2, 10 or 11, nothing written) if:
  - the month isn't written as `YYYY-MM` (exit 2);
  - the month is outside the data;
  - a file outside the read window could hold events of that month;
  - a file of the month is missing or differs from the manifest (SHA-256).

  All five guard cases were tested, and `lake.probe` was unchanged afterwards.
- **It replaces exactly that month** in the month-partitioned tables, each in one commit. Every built row must fall inside the month, or nothing is written.
- **Corrections:** the month's corrections are re-applied, with a `pre_corrections_<run_id>` tag taken first.
- **Promotions:** only the promotions affected by the month are updated; the other rows are recomputed and must equal the stored ones before writing.
- **Results:** six risk months were damaged on purpose and reprocessed. Each result equalled the full build, and the other months' rows were unchanged.

**Rules.**
1. **`--dataset history` for `lake.kk`.** There is no automatic guard (§2a).
2. **Reprocess a month only after its late-arrival margin has passed** (7 days after month end: `MONTH_LATE_MARGIN_DAYS`). Events arriving later than that can't be in the run.
3. **The month's tables must exist.** A month run never creates tables: with tables missing it stops with exit 11 and tells you to run `--stage all` first.
4. **Before:** note each table's current snapshot ID (§2, step 3).
5. **After:**
   - verify as in §2d;
   - compare the month with its previous version by time travel:
     ```sql
     SELECT count(*) FROM lake.kk.events VERSION AS OF <previous_snapshot_id>
     WHERE event_ts >= TIMESTAMP '2025-12-01' AND event_ts < TIMESTAMP '2026-01-01'
     ```
     against the same query on the current version;
   - other months: unchanged.

**VERIFIED at full scale (2026-12-16, `task92_output.txt`, Step A):** month 2025-12 on the full history, 1 cold + 3 warm. Each run left the month identical to the version before it and the other months' files untouched, and each recorded `succeeded`. Duration: 761 s cold, about 635 s warm. **Expect about 10–13 minutes, not 3** (7.2 and 8.5 min in two runs after the orders-step change of 2026-12-19).

**VERIFIED at full scale after maintenance (2026-12-16, ADR-002 C-3, K2 and K3):**
- 2025-12: run `r20261216T101108Z-6d449f`, 647 s;
- 2026-02, the month holding all clickstream rejects: run `r20261216T103046Z-21310c`, 679 s.

Each followed a maintenance run. Each left every table identical to the version before it (exact row comparison) and the other months' files untouched.

### 3a. The `rejected_rows` layout guard and its migration

**The guard. (VERIFIED: dev R6b, `task94_output.txt` §5; never triggered on `lake.kk`.)**
- **What it checks:** before any write, every month run and full rebuild checks that `rejected_rows` is partitioned by exactly `source`, `period_month` (read through Iceberg's API, not `DESCRIBE`), and that no data file is left in the old layout.
- **What it does otherwise:** stops with **exit 12** and writes nothing to that table. The message observed on the development copy:
  ```
  STOP (exit 12): lake.probe.rejected_rows: partition fields [], expected ['source', 'period_month']: migrate the table first. Nothing was written to this table.
  ```
- **What it may leave:** the check runs when each stage writes. So a stage that reaches it after an earlier stage committed leaves that earlier stage's tables on the new run, as in §2. In the dev test (a month run) the stop came before any table was written, and only `pipeline_runs` changed.
- **When to expect it:** after a rollback of `rejected_rows` to before `pre_rejected_partition_20261216`, or on a table created by older code.

**The migration. (VERIFIED: dev R6c; `lake.kk` K1, run `r20261216T100447Z-b29f16`, 38 s, all 8 checks PASS; `task94_output.txt` §5–§6.)** One job, under the launcher lock, does:
1. **Preflight:** stop if the table is already partitioned or has unexpected partition fields.
2. **Tag the way back:**
   ```sql
   ALTER TABLE lake.kk.rejected_rows CREATE TAG `pre_rejected_partition_<date>` AS OF VERSION <current_snapshot_id>
   ```
3. **Add the partition fields** (metadata only; the data snapshot is unchanged):
   ```sql
   ALTER TABLE lake.kk.rejected_rows ADD PARTITION FIELD source
   ALTER TABLE lake.kk.rejected_rows ADD PARTITION FIELD period_month
   ```
4. **Rewrite every file into the new layout:**
   ```sql
   CALL lake.system.rewrite_data_files(table => 'kk.rejected_rows', options => map('rewrite-all', 'true'))
   ```
5. **Check, and exit 11 on any difference.** Each check compares with the tagged version:
   - the row count is equal, and `EXCEPT ALL` both ways is 0;
   - the partition fields are `source`, `period_month`;
   - no file is left in the old layout, and no file holds more than one source or month (from file bounds and null counts);
   - the other tables' current snapshots are unchanged;
   - the earlier tags are unchanged, and the only new tag is the migration's own.

The migration job itself (`rj_migrate.py`) is **not** part of `work/jobs/`, because it is a one-off. Its exact source, as executed, is in `task94_output.txt` §3. **Undoing it (PROPOSED, not tested):** roll `rejected_rows` back to the tag (§4b). A rollback moves only the current snapshot; the partition spec stays `source`, `period_month`. The restored file is then in the old layout, so the next run is expected to stop with exit 12 until step 4 is run again.

### 3b. Safe order for maintenance and month runs

**VERIFIED** on dev (R2–R5) and on `lake.kk` (K2–K4):
1. **Never run them at the same time.** Both take the writer lock, so the second one exits 75 (§0).
2. **Maintenance then a month run, or a month run then maintenance:** both orders are safe now. Before 2026-12-16 maintenance followed by a month run or a full rebuild failed at `rejected_rows` (ADR-002 C-3).
3. **Before maintenance,** tag any version that must stay reachable longer than 7 days (§4).
4. **After a month run,** check the run's catalogue checksum: `kk.catalogue_sha256` in its stage results in the run log. It should not be empty. Since the 2026-12-16 lineage fix it is found even when the newest `products` snapshot is a maintenance commit. An empty value means `products` was changed by something other than the pipeline or maintenance, or that the snapshot carrying the checksum was expired. Record it in the incident notes.

---

## 4. Roll a table back to a known-good version

**4a. Read a known-good version without changing anything. (VERIFIED)**
```sql
SELECT count(*) FROM lake.kk.events VERSION AS OF 'history_build_20261216'
SELECT ... FROM lake.kk.order_lines VERSION AS OF 'pre_corrections_<run_id>'   -- before Finance's corrections
```
Evidence:
- the tags were read through and fingerprinted before and after the transition (`task92_output.txt`);
- the before/after-correction figures were read by time travel (`task61_output.txt`).

Use this first. Often it answers the auditor or the analyst without touching the tables.

**4a-bis. Read every table as of the last successful run**, so a report doesn't pick up a run that is half-finished.
After a failed **full** rebuild, repeat the full rebuild (§2a): a month run instead would build on the half-written
tables, and the reader would then include them (from reading the code, not tested).

```python
import sys; sys.path.insert(0, "/home/jovyan/work/jobs")
from kk.spark import get_spark, pin_published_run
spark = get_spark("report")
pin_published_run(spark)  # views pinned_<table>; returns the run id
spark.sql("SELECT count(*) FROM pinned_order_lines").show()
```

It stops with an error if maintenance has expired a version it needs (`task96_output.txt` §34).

**4b. Point a table back to an earlier version. (VERIFIED on `lake.kk.events`, 2026-12-16, `task93_output.txt`, Step D correction)** Iceberg's procedure moves the table's current pointer. It deletes nothing, and the newer versions stay readable, so the move itself can be undone the same way:
```sql
CALL lake.system.rollback_to_snapshot(table => 'kk.events', snapshot_id => <snapshot_id>)    -- an earlier version of the same line
CALL lake.system.set_current_snapshot(table => 'kk.events', snapshot_id => <snapshot_id>)    -- any version, e.g. a tag's
```
Used once for real: `events` was moved back from the version a maintenance run had written to the version before it. Before the move, the job checked that both versions held the same content. Afterwards it checked the current version, content, tags and layout. The guarded job is in `task93_output.txt` (`d_rollback.py`). `set_current_snapshot` itself has not been run.
The tag's `snapshot_id` comes from `SELECT name, snapshot_id FROM lake.kk.events.refs`.
- **It writes, so it must run through the launcher.** Use a small job holding the lock, like the guarded rollback job above. Never run it from an ad-hoc session.
- **Roll back all 8 data tables to the same build**, e.g. every table to its `history_build_20261216` version, or the tables will be mixed. Restoring a single table is safe only when no other table depends on it.
- **Do not roll back `pipeline_runs` or `reconciliation_log`.** They are the audit trail and must keep the record of the failure.
- **Afterwards:**
  - check that each table's current snapshot ID equals the intended one;
  - run the fingerprint checks against the tag (`task92_output.txt` shows the method);
  - record what was done in the incident post-mortem.
- **Later runs read the rolled-back version.** After a rollback the newest committed snapshot is no longer the current one. The pipeline reads its inputs at the *current* snapshot (the table's `main` reference), so a later month run builds on the restored data, not on what was rolled back. **VERIFIED (dev scale)** (`task96_output.txt` T4).

**Never use for recovery:** `DROP TABLE`, deleting snapshots, deleting tags, or deleting files by hand.

**On 2026-12-20 maintenance was run on `lake.kk` keeping 4 days instead of 7** (a one-off setting, `task96_output.txt` §21): untagged versions committed before 2026-12-16 06:24 UTC no longer exist, apart from each table's newest 5. Every tagged version remains.

**Maintenance limits rollback.** `maintain.py --apply` expires untagged snapshots older than 7 days. After that, only tagged versions and the last 7 days can be rolled back to. Tag a version before maintenance if it must stay reachable.

---

## 5. Clean up what a failed run left behind

| Leftover | Action | Status |
|---|---|---|
| A `started` row with no end row | Nothing to do. The next pipeline run back-fills `failed` or `stopped` from the launcher record | **VERIFIED** (`task56_output.txt`, `task92_output.txt`) |
| Unreferenced data files from a killed write | Invisible to readers. Dry run first: `launch.py maintain.py` (it lists the orphan files per table). Then `launch.py maintain.py --apply --orphan-days 1`: removes files no version references, older than 1 day (Iceberg's minimum: younger files may belong to a write in progress). The same run compacts small files and expires snapshots older than 7 days, never tagged ones | **VERIFIED (test copy)** (`task93_output.txt`, Step D: a planted orphan removed; data, tags and current files checked unchanged). Maintenance has since been applied to `lake.kk` (Step D; K2 and K3 on 2026-12-16, each with RESULT PASS). The orphan removal of a planted file was tested only on `lake.probe`. **On the day of the failure the dry run lists nothing,** because the files are younger than 1 day: the rehearsal left 186 files (466 MB) and the dry run showed 0 (`task96_output.txt` §17). Run it again the next day |
| A launcher record left `running` by a dead container | Leave it. It is history, `--status` shows FREE and lists it on a `STALE` line, and the next pipeline run records the run as `abandoned` | **VERIFIED (test copy)** (`task96_output.txt` §17) |
| A `pre_corrections_<run_id>` tag from the failed run | Keep it: it marks a real earlier state | Rule |
| Test tables in `lake.probe` | Drop only through the launcher with a drop job, never in `lake.kk` | **VERIFIED** (`task93_output.txt`) |

How to find unreferenced files, read-only: compare the files under `/home/jovyan/lake/warehouse/kk/<table>/data` with `SELECT file_path FROM lake.kk.<table>.all_data_files`. This check was run on 2026-12-16: 0 unreferenced files in any table (`task92_output.txt`).

---

## 6. A new export with a changed column (drill 2)

**What protects the numbers.** Before Spark starts, the raw-schema gate (`jobs/check_raw_schemas.py`) checks every file's columns against the known formats: no missing, extra or retyped column. A full rebuild also checks that the file list equals the manifest. Anything else stops the run with **exit 10 and nothing written**. The reason: Spark reading Parquet with a schema turns a missing or renamed column into silent nulls.

| Case | Status |
|---|---|
| A file whose column was renamed is refused, naming the file and the missing and unexpected columns | **VERIFIED** (`task51_gate_negative_output.txt`: `price_ghs` → `price_cedis`, RESULT FAIL; `task53_output.txt` RT1: `promotions.csv` with a renamed column gave exit 10, Spark never started, nothing created) |
| A month run's file that differs from the manifest is refused | **VERIFIED (dev scale)** (`task81_output.txt`, `selected_file_damaged`) |
| The checksum manifest itself is missing: exit 10 before anything is read or written | **VERIFIED (dev scale)** (`task96_output.txt` T1) |
| A **new** export beside the history with a renamed, added, retyped or removed column: a full rebuild stops with exit 10, naming the column. A month run that reads the file stops the same way | **VERIFIED (dev scale; the checks run on a copy of the data, not a full pipeline run)** (`task96_output.txt` §16) |
| A **new** file with the usual columns (not in the manifest): a full rebuild stops with exit 10, and so does a month run that reads it. A month run ignores a new clickstream file holding no events of that month | **VERIFIED (dev scale, same test)** (`task96_output.txt` §16) |

**When the gate stops a run:**
1. Read the gate lines in `<run_id>.log`: the file, the closest known format, the missing and unexpected columns.
2. **Nothing was written.** Confirm that `--status` is FREE and that no table has a new snapshot.
3. Decide with the data owner whether the change is legitimate (for example a renamed column carrying the same values) or an error in the export.
4. **If legitimate (rehearsed on development data with a renamed orders column, `task96_output.txt` §36):**
   - add the new format to `kk/schemas.py`;
   - for orders, also teach `jobs/pipeline.py` to recognise it (`order_files`), read it (the list of formats in
     `build_orders`) and map the renamed column;
   - add the file's line to the manifest (`<sha256>  ./<path>`); the gate keeps refusing the file until both are done;
   - rebuild into `lake.probe` first and check the counts, then re-run for `lake.kk`.

   Never relax the gate to let the run through.
5. **If an error:** leave the file out and ask for a corrected export. The raw folder is evidence: don't modify, move or delete the generator's files.

---

## 7. After any incident

Write a blameless post-mortem in `postmortems/` within a day:
- timeline;
- effect on Nana's numbers;
- how it was detected;
- what this runbook got right and wrong;
- contributing factors;
- follow-up actions taken.

**Update this runbook** with what you learned, and change the status labels where a PROPOSED step has now been used.
