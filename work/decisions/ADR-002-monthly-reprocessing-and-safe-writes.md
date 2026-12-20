# ADR-002: Make a calendar month the unit of rebuild, replacing it with one atomic overwrite-by-filter per table, and stop loudly on unexpected file schemas

- **Status:** Accepted (2026-12-20, by the decision owner), **with the instructor's two incident drills still outstanding.** Neither the drills nor their post-mortems have been performed. If a drill exposes a problem, this ADR will be revised or superseded.
  - **Accepted on this evidence:**
    - single-month results equal the full rebuild: six risk-selected months and an empty month on the development copy (`evidence/task81_output.txt`, C-2 below), and month 2025-12 on the full history (`evidence/task92_output.txt`; `evidence/task96_output.txt` §20 and §22);
    - a killed write left no table half-written (`evidence/task81_output.txt` V8; rehearsal on the full history in the test area, `evidence/task96_output.txt` §17). **This holds within each table only:** tables commit one after another, so after the rehearsal kill six data tables showed the new run while `events` and `promotion_performance` still showed the previous one, until the rerun;
    - a changed column in a new export stops the job (rehearsal on the development copy, `evidence/task96_output.txt` §16).
  - The two rehearsals are not the instructor's unannounced drills.
  - **History:** Proposed from 2026-12-14; snapshot-ID pinning for report sessions accepted that day (**decided, not built**); month equality met 2026-12-15; the `rejected_rows` defect and its fix (C-3) added 2026-12-16.
- **Date:** 2026-12-14
- **Decision owner:** the data engineer (me). No business rule is involved. The calendar month is in UTC: Ghana time = UTC with no daylight saving (F-06).

## Context

Statements that were later found wrong have been replaced by the correction, tagged **[Updated]**, **[Corrected]** or
**[Refined]** with its date.

- **What the brief requires:**
  - "one month reprocessed in under 3 minutes without touching the others, measured";
  - "a command that reprocesses a single month on its own".
- **What the rubric requires:** single-month reprocessing "gives the same result as a full rebuild".
- **Drill 1:** the instructor kills a job part-way through a write. We must show from table history whether Adwoa could have seen a half-written result, then recover.
- **Drill 2:** a column changes in a new export. The pipeline must handle it or "stop loudly"; silently wrong numbers is the failure being tested.
- **Facts from the data:**
  - Orders arrive as monthly exports, plus at least one re-export of an earlier month (F-02).
  - With the app-clock correction, every order line's month equals the month its export covers (T15, T16).
  - Clickstream files arrive per day or per 15 minutes in the new layout (F-07), and some arrive late: the re-sent file was 6 days late (F-03).
  - Two physical schemas exist for orders (`customer_id` long until 2025-07-02, text from 2025-08-02) and two for the clickstream (F-01, F-05).

## Decision

- **The rebuild unit is a calendar month (UTC)**: the month of `event_ts` for events, and of `order_ts_utc` for order lines. `rejected_rows` carries `period_month`.
- **Rebuilding a month:**
  1. `writeTo(table).overwrite(<month predicate>)` for `events`, `order_line_exports`, `order_lines` and `rejected_rows`: one atomic commit per table that replaces exactly that month.
  2. The corrections merge for that month (ADR-001).
  3. Reconciliation for that month.
  4. Recording the run in `pipeline_runs`.
- **A full rebuild** is the same procedure over every month.
- **Before any read**, each raw file's footer schema is checked against the known variants. An unknown variant stops the run with the file, column, expected type and found type.

### Decision history

**C-1, 2026-12-14: Correction. Iceberg does not refuse month replacement on non-aligned ranges or unpartitioned tables.** *(Refined 2026-12-15 by C-2: true only when every data file lies wholly inside or outside the filter.)*

- **The earlier claim (kept, struck through, where it appears below):** overwrite-by-filter would be refused unless the filter covered whole partitions. So an unpartitioned table would force `MERGE` (Alternative B), and partitioning was "coupled" to this ADR.
- **Why it was wrong:** it rested on my expectation of Iceberg's behaviour, not on a test. Capability probe `evidence/probe_iceberg_output.txt` (Spark 4.1.2, Iceberg 1.11.0, synthetic tables in `lake.probe`) observed:
  - **2a:** a February predicate on a month-partitioned table replaced February exactly. January was preserved, and `main` was untouched.
  - **2b:** a January predicate with an **empty** result removed January (this confirms the reason Alternative A is rejected).
  - **2c:** a predicate covering only 1–12 February, which is **not aligned** to the monthly partitions, was **accepted**. The one row in February but outside that range (15 Feb) was preserved. *Limit:* no row lay inside the range, so this test shows acceptance and preservation, not deletion inside a partial range.
  - **2d:** a January predicate on an **unpartitioned** table was **accepted**. The January row was replaced, and the February row was preserved.
  - **Not measured:** whether each commit removed whole files or rewrote files. Run time and the amount rewritten are therefore unknown.
- **What Iceberg permits vs what this pipeline allows:** Iceberg accepting a range doesn't make that range safe for Nana's numbers. The month is our business and reconciliation unit, and the rubric requires a month reprocess to equal a full rebuild. So the pipeline applies its **own** rules (proposed 2026-12-14; implemented and tested in C-2 below):
  - accept only a calendar month given as `YYYY-MM`;
  - build the predicate itself as `[first instant of the month, first instant of the next month)` in UTC, never from a user-supplied range;
  - check that every row about to be written falls inside that predicate, and stop loudly otherwise. *Untested:* whether Iceberg itself would reject out-of-range rows in an overwrite, so the pipeline can't rely on it.
- **Statements corrected:** Alternative B (fallback); Consequences ("What this costs", coupling; "What it costs the client", expected refusal); "What would make me revisit this" (two triggers). Nothing else in this ADR depended on the claim.

**2026-12-14: Report sessions read a published run pinned by snapshot ID. ACCEPTED by the decision owner, with conditions.**

- **Not built.** The pipeline has no publication-pointer table and no pinned report views; only the probes in `evidence/` test the idea. So today anyone querying `lake.kk` can see tables from different runs after a run fails part-way.
- **[Updated 2026-12-20] Built in part.** `kk.spark.pin_published_run` gives a report session views at the exact snapshot
  IDs of the last successful run, using the run log (`pipeline_runs`, one commit per successful run) as the pointer.
  Conditions 1, 3 (that each snapshot exists), 4 and 6 are met. **Not built:** run tags (conditions 2 and 5), so
  maintenance can expire an old published version; the helper then stops with an error. `evidence/task96_output.txt` §34.
  **Also not covered (from reading the code, not tested):** a month run made after a failed full rebuild, instead of
  repeating it, writes on top of the part-written tables, so the published versions can hold some of its rows. After a
  failed full rebuild, repeat the full rebuild.

- **Context:** tables are published one at a time, and our hadoop catalog has **no multi-table atomic commit** (probe `evidence/probe_iceberg_output.txt` test 5). The preferred direction (not yet accepted as a whole) is *version-aware reporting*:
  - runs write on branches;
  - every table gets a run tag;
  - **one** commit to a small publication-pointer table records the run and each table's snapshot ID;
  - report sessions read only what the pointer names.

  Probe `evidence/probe_version_reporting_output.txt` verified that this keeps report sessions consistent while a new run publishes.
- **Decision (six conditions):**
  1. Session views use the **exact snapshot IDs** in the publication pointer, not tag names.
  2. Run tags stay, to **protect** those snapshots from expiry.
  3. Before creating views, setup checks that every referenced snapshot exists **and** that its tag still points at that exact ID.
  4. Any missing or mismatched snapshot or tag **stops setup with a clear error**. Never fall back to `main`.
  5. Tags of the current published run, and of older runs that may still be in use, are not removed.
  6. **Snapshot IDs identify the data version; tags protect the snapshot from expiry.**
- **Evidence (`evidence/probe_snapshot_pinning_output.txt`, synthetic tables):**
  - id-pinned views read the recorded version and are unaffected by a later publish;
  - once tags were dropped, expiry removed the snapshots **even though the pointer still recorded their IDs**, and the open session then failed with "Cannot find snapshot with ID …";
  - bad IDs are refused, never answered from `main`.
- **Explicit limitation:** this guarantee covers **only** sessions that go through the pointer. Users querying `lake.kk` tables directly through `main` can see tables at different runs (`evidence/probe_version_reporting_output.txt` test 4).
- **Open (not decided):**
  - R1: how long report sessions may stay open;
  - R2: how we know an old run is no longer in use;
  - R3: the retention period for older runs;
  - R4: how expiry is coordinated with that retention.

  **[Updated 2026-12-14]** Decided in principle: see the single-writer entry below.


**2026-12-14: Single writer, enforced by an OS file lock. ACCEPTED IN PRINCIPLE by the decision owner.**

*Status at 2026-12-16:* implemented as `jobs/launch.py` and tested (`evidence/task52_output.txt`, S0–S15). V1 passed and the W4 prototype passed on 2026-12-14 (`evidence/probe_w4_output.txt`); W1–W3, L1 and L2 are answered or closed (below). The paragraphs that follow keep the original proposal, with dated updates.

- **Context:** a change to `main` during a run blocks publication. A change made after the pre-publication check can leave `main` mixed across tables (`evidence/probe_version_reporting_output.txt` test 9b). Checking just before publishing is check-then-act, so it can't prevent this. The hadoop catalog offers no lock service.
- **Decision:** every write to `lake.kk` holds one exclusive `flock` on `/home/jovyan/lake/locks/kk_writer.lock` for its whole duration, from before branch creation until `main` housekeeping is complete. A busy lock means exit, not wait.
  - **Covered:** runs, monthly reprocessing, recovery, compaction, snapshot expiry, orphan-file cleanup, schema changes and manual writes.
  - **Not covered:** readers on pinned snapshots, which take no lock.
  - **The file:** never deleted; its existence doesn't mean the lock is held (check with `flock -n` or `lslocks`). **[Updated 2026-12-14]** The folder and file were created for the V1 test and remain in place. **[Updated 2026-12-16]** The production launcher uses them.
- **One shared launcher (built, `jobs/launch.py`; this paragraph is the original proposal):** every write job, whether started from the terminal or from **Jupyter**, starts through one launcher. The launcher runs the job in a **dedicated process group**, holds the lock with `flock -n` around the job for its entire run, and writes the owner details into the file as a clue only.
  - Notebooks call the launcher, for example as a subprocess, and don't write `lake.kk` from their own kernel. This is the intended behaviour, so that there is no unprotected notebook route and the lock is never tied to a long-lived kernel. **[Updated 2026-12-16]** Implemented and verified, including from a real JupyterLab kernel (`evidence/task52_output.txt` S13–S14).
  - Write jobs refuse to start unless the launcher started them; **[Updated 2026-12-14]** A prototype check (token match, lock held, an ancestor process holds the locked descriptor) passed W4 (`evidence/probe_w4_output.txt`). **[Updated 2026-12-16]** Built into `jobs/kk/spark.py` (`write_self_check`) and tested (`evidence/task52_output.txt`); L1 closed.
  - **W4 prototype probe, 2026-12-14 (`evidence/probe_w4_output.txt`): investigation complete; all 15 checks passed (T1–T10).** Prototype launcher, synthetic `lake.probe` table, proposed lock path. Results:
    - **T10 (key result):** after the launcher was killed, the Spark JVM **alone** held the lock for 36 s (35 one-second samples). All 7 competing launcher attempts got BUSY. The lock became free only after the JVM exited.
    - Terminal and notebook launches each got an **independent process group**, separate from the kernel, `jupyter-lab` and `tini` (T1a, T1b).
    - The JVM **inherited the locked descriptor**; the Python driver had none (T2).
    - Killing only the Python driver didn't release the lock while the JVM was alive (T3). Killing only the launcher: the job continued and finished, with no second owner (T4).
    - Interrupting, restarting and shutting down the kernel didn't stop the independently launched job, which kept the lock and completed (T5). **[Updated 2026-12-14]** With the production launcher started from a real JupyterLab kernel, a kernel restart or shutdown **does** stop the job cleanly (SIGTERM, lock released, no half-written table): `evidence/task52_output.txt` S14b–S14c, recorded there as a failure against the plan.
    - The self-check refused improperly launched jobs in all tested cases: no token, forged token, and a real token copied from the lock file (T6a–T6c, T6e). A launcher-started job passed (T6d).
    - Jupyter got BUSY in 0.14 s with the owner details, and no new Spark process started, while a terminal job held the lock (T7).
    - SIGTERM to the launcher was forwarded to its group, and the lock was free 0.2 s later (T9).
    - After the launcher died, `/proc/locks` and `lslocks` showed the **dead launcher's PID**; only a `/proc/*/fd` scan identified the real holder, the JVM (T8).
  - **W4 limitations:**
    - a **prototype**, not a production launcher;
    - launch from the real JupyterLab interface not tested (the kernel was started with `jupyter_client`);
    - interrupting a blocking `subprocess.run` not tested;
    - failure **in the middle of an Iceberg commit** not tested (T9 signalled before the first write; T3 killed between commits);
    - direct writes through a notebook's own SparkSession remain **outside launcher protection**;
    - the token and self-check are an **operational safeguard, not a security boundary**;
    - after launcher death, holders must be found by a `/proc/*/fd` scan;
    - signalling a surviving process group after launcher death needs a documented and verified procedure (L2).
- **Guarantees and limits:** the lock protects **cooperating** writers only. `flock` is advisory, so a writer that bypasses the launcher is **not prevented**.
  - The pre-publication check (`main` unchanged since branch creation) **detects** a bypassing change made **before** the check. It **cannot** prevent one made immediately **after** it.
  - A post-run audit of snapshots without a known `run_id` **may** identify other bypasses afterwards. It is proposed and untested as an audit.
- **Evidence (`evidence/probe_writer_lock_output_B.txt`, `evidence/probe_writer_lock_output_C.txt`, synthetic, `lake.probe`, lock on `/tmp`):**
  - one owner (C1);
  - released when the whole process is killed and when only the driver JVM is killed (C2a, C2b);
  - a frozen owner keeps the lock, so there's never a second owner (C3);
  - exactly one winner in 10 rounds of 8 near-simultaneous starts (C4);
  - released after success (C5);
  - recovery after a crash after tagging and after the pointer commit left the pointer intact (C6);
  - compaction skipped while a run held the lock (C7);
  - the Iceberg lock row is not atomic (B2, B3).

  **[Updated 2026-12-14]** V1 passed 2026-12-14 (`evidence/v1_lock_path_output.txt`): all four `flock` scenarios passed on `/home/jovyan/lake/locks/kk_writer.lock`, on the `kk-lake` volume verified as **ext4**: one owner; a second non-blocking attempt got BUSY; after the owner was killed, another process acquired the lock; and 10 rounds of 8 simultaneous processes each produced exactly one owner. No process held the lock after the test. The lock file remains in place and **must never be deleted**. Evidence: `work/evidence/v1_lock_path_output.txt`. V1 verifies the **lock mechanism on the proposed filesystem only**, not the shared launcher, Jupyter enforcement or production integration.
- **Crash outcomes by stage.** Recovery decides by the pointer and never writes it.

  | Crash during | State left | Pinned reports | Recovery | Evidence |
  |---|---|---|---|---|
  | Acquiring the lock | Nothing done | Unaffected | None needed | **Tested** (C2a) |
  | Recovery itself | Part of the clean-up done | Unaffected | Run again; steps designed to be repeatable | **Not tested**: inferred from design |
  | Branches or writes (branch-only partial write) | Branches with partial data; possible orphan files | Unaffected | Drop the branches; orphan-file cleanup later, under the lock | **Not separately tested**: inferred from the C6 tag case |
  | Tags | Tags of an unpublished run | Unaffected | Drop its tags and branches; keep published runs' tags | **Tested** (C6, run r2) |
  | Pointer commit | Old or new pointer, never half | Old run before, new run after | As "tags" if not committed, else as "moving `main`" | Before and after the commit **tested** (C6). **A crash during the commit is not tested**: this relies on Iceberg's single-table atomic commit |
  | Moving `main` | Some tables moved, others not; direct-`main` readers see a mix | Unaffected | Complete the moves from the run branches | **Tested** (C6, run r3) |
  | Verifying | Everything moved | Unaffected | Find a match, drop leftover branches, record completion | **Not tested**: inferred |
  | Release | — | — | The lock frees itself | **Tested** (C2a, C2b) |

  If a published run's branch is gone and `main` doesn't match, recovery **stops loudly** and doesn't guess.
- **Hung owner: an operator procedure, never automatic reclaim and never by elapsed time alone:**
  1. **Trigger:** the job exceeds the maximum run time (W1).
  2. **Identify the holder:** **[Updated 2026-12-14]** scan `/proc/*/fd`; `lslocks` and `/proc/locks` can show a dead launcher's PID (`evidence/probe_w4_output.txt` T8). The file's details are not relied on alone.
  3. **Stuck or slow?** Observe progress over a fixed window: Spark API task counts, CPU time, log growth, process state. Any progress means wait.
  4. **Verify the process group:** list every member of its process group. Signal it only if it contains **only** the intended job's processes. Never if it includes `jupyter-lab`, `tini`, a kernel or an unrelated process, or if the PGID is 1 or Jupyter's group.
  5. **Stop it:** `kill -TERM -<pgid>`, then `kill -KILL -<pgid>` only if needed.
  6. **Confirm** the lock is free, run recovery, and record the stop.
- **Alternatives:** G, H, I below.
- **Open:**
  - **V1: PASSED 2026-12-14** (`evidence/v1_lock_path_output.txt`), closed;
  - **W1:** the maximum-run-time threshold. **Provisional value set 2026-12-15 (C-2):** 3 × the longest measured dev run per run type: month run 3 × 178 s = 534 s (about 9 min), full rebuild 3 × 313 s = 939 s (about 16 min). **Superseded:** the full-history thresholds are in `runbooks/recovery.md` §1. The dev values here would wrongly treat every full-history run as stuck; recalibrate both with full-scale timings;
  - **W2:** whether maintenance procedures carry `run_id` (answered: they don't; maintenance commits are identified by operation `replace`, `evidence/task93_output.txt` Step D);
  - **W3:** the runbook text (written: `runbooks/recovery.md`);
  - **W4: investigation COMPLETE 2026-12-14** (prototype, `evidence/probe_w4_output.txt`);
  - **L1 (closed 2026-12-14):** the production launcher and self-check, re-tested including the real JupyterLab interface and blocking `subprocess.run` interruption (`evidence/task52_output.txt` S0–S14);
  - **L2 (closed 2026-12-14):** a verified procedure for signalling a surviving job group after launcher death: `launch.py --stop` (`evidence/task52_output.txt` S10).

**C-2, 2026-12-15: month reprocessing built and tested (`evidence/task81_output.txt`). Correction to C-1: overwrite-by-filter can only remove whole data files.**

- **What was built** (`work/jobs/pipeline.py --month YYYY-MM`, through the launcher; rules agreed with the decision owner):
  - **Read window:** old-layout folders M and M+1 (they are arrival months: folder M+1 holds M's last days); new-layout `ingest_date` folders from the 1st of M to the last day of M + 7 days (`MONTH_LATE_MARGIN_DAYS`; measured lag at most 3 days, the re-sent file 6 days).
  - **Guards before any read:** every other clickstream file is shown, from its footer `event_ts` min/max, to hold no event of M, otherwise the run stops; every manifest-listed file of the read window, every order export and the reference files must be present and selected; the schema gate runs on the selected files only, with a SHA-256 check of each against the manifest.
  - **Writes:** `events`, `order_line_exports` and `order_lines` are replaced by the month predicate (every built row must lie in M, otherwise nothing is written); `rejected_rows` by source and `period_month`. Finance's whole list is re-classified against all lines and `correction_list` rewritten, so unmatched refunds stay traceable and unapplied; the corrections whose line is in M are re-applied by tag `pre_corrections_<run_id>` plus one `MERGE` limited to M. `products` and `promotions` are not written.
  - **`promotion_performance`:** only the affected promotions (window or any selected baseline day in M) are rewritten, with **one `MERGE` keyed on `promo_code`**, after proving that every other promotion recomputes identically.
  - **Audit:** `pipeline_runs` records `mode = month` and the month; `reconciliation_log` stores the same equations with `scope = month:YYYY-MM`, so month and full reconciliations stay distinguishable.
- **Correction to C-1.** `evidence/probe_iceberg_output.txt` showed that Iceberg accepts a filter that is not aligned to partitions. `evidence/task81_output.txt` showed the limit. Overwrite-by-filter is a delete of whole data files: when a data file holds rows on both sides of the filter, Iceberg refuses the commit ("Cannot delete file where some, but not all, rows match filter"). It happened on the unpartitioned `promotion_performance` (one file, 6 of 74 rows), so that table is updated by `MERGE` instead. The refusal is loud, never silently wrong. My reading of the cause comes from the error message and the table having one file; it was not probed separately.
  - **Consequence for the layout ADR (ADR-004):** the month tables must keep month boundaries as file boundaries, that is, partitioned by month or by day. An unpartitioned or differently grouped month table would make the month write fail loudly and need `MERGE`. C-1's statement that the partitioning no longer constrains the method is true only when that holds.
- **Evidence (`evidence/task81_output.txt`; dev, `lake.probe` only, `lake.kk` only read and unchanged):**
  - **Equality:** for 2024-10, 2025-07, 2025-11, 2026-02, 2026-03 and 2025-12, the month was damaged in `lake.probe` and reprocessed alone. All 8 data tables equal the full rebuild row for row, and per-month checksums of all 25 months match. The data files of every other month are the same files before and after.
  - **Corrections:** 2026-03 re-applied its 28 corrections (+2,209.00 GHS of discount, originals kept); other months applied none; the list stayed 28 applied, 2 duplicates, 5 unmatched.
  - **Promotions:** exactly the expected affected set was rewritten each time (4 to 9 promotions); every other row kept its values and its earlier run id.
  - **Empty month (V5):** 2026-10 (no orders) removed a stale injected order line.
  - **Guards (V6):** a bad month string (exit 2), a month outside the data, an event of M in a folder outside the window (exit 11), a missing and a damaged selected file (exit 10) each stopped before writing.
  - **Re-run safety (V8):** the same month twice gives the same result; a month run killed after its order tables committed left every table on either its old or a fully committed snapshot (no half-written table); the next run back-filled it as failed and finished the month.
  - **Timing (dev):** month runs 143 to 178 s, under the 3-minute target at dev scale only. Orders 73 to 83 s, events 20 to 52 s, promotions 26 to 32 s, file selection and gate about 3 s.
- **Defects found by the tests, each fixed only after the decision owner's approval** (failed attempts kept in the evidence):
  1. the promotion update by filter (above);
  2. a total over zero order lines read as NULL in the corrections read-back (empty month);
  3. the coverage check built its folder list from the files it found, so a whole missing folder went unnoticed and the month was written 276 events short in the test namespace. It is now derived from the expected read window.
- **Limitations:**
  - **Orders read in full:** the orders stage still reads and checks all exports for every month run (about half of a month run's time), so it grows with the history. Measured at full scale: 343.3–450.4 s of a 10.2–12.7-minute month run (`evidence/task92_output.txt`, `evidence/task93_output.txt`, `evidence/task94_output.txt`). Update 2026-12-19: after the orders-step change, 180 s of a 7.2-minute month run (one run).
  - **Manifest needed:** the coverage and integrity checks need the dataset's manifest (dev only so far).
  - **Fixed margin:** an event more than 7 days late stops the run (it is not left out); recovery is a full rebuild or a reviewed margin change.
  - **Tables between runs:** a run that dies between tables leaves them on different runs until the month is re-run (V8).

**C-3, 2026-12-16: A defect found after maintenance. `rejected_rows` relied on accidental file boundaries; fixed by partitioning it by `source` and `period_month`.**

- **What failed.** A month run of 2025-12 on `lake.kk` (run `r20261216T083110Z-e04b20`, a speed experiment that was later reverted) stopped with exit 1 while writing `rejected_rows`: "Cannot delete file where some, but not all, rows match filter".
  - **What it left:** `order_line_exports`, `order_lines` (2025-12) and `correction_list` had already been rewritten with content identical to before (checked read-only: 0 differing rows each way). `pipeline_runs` shows only `started`, and its tag `pre_corrections_r20261216T083110Z-e04b20` exists.
  - **What it didn't touch:** `rejected_rows`, `events` and `promotion_performance` were unchanged.
  - **How it was resolved:** it was not recovered by hand. The K2 run below rewrote December consistently.
- **Root cause.**
  - `rejected_rows` was unpartitioned, and each stage replaces its own slice by filter (ADR-004, "Why `rejected_rows` is partitioned"). By C-2, that works only while every data file lies wholly inside or outside the filter.
  - Before maintenance, it did: month runs on `lake.kk` replaced `rejected_rows` slices successfully, for example 2025-12 in run `r20261216T052549Z-246045` (`evidence/task93_output.txt`, Step C). That held **only by accident**: each write produced files of one source and month, and all 429,495 clickstream rejects happen to fall in 2026-02. The 1,871 data files on disk (all snapshots) were **not** checked one by one.
  - The first maintenance run on `lake.kk` (Step D) compacted the table from 207 files into **one** file holding clickstream rows (2026-02) and correction rows (no month).
  - From then on, **every month run and every full rebuild** would be refused at `rejected_rows`, after the order tables had already committed.
- **Why the earlier tests missed it.** C-2's tests and the full-scale month runs all ran **before** any compaction of `rejected_rows`. The design never stated that it relied on those file boundaries.
- **Decision (approved by the decision owner).** Partition `rejected_rows` by identity `source` and `period_month` (ADR-004, Decision item 4).
  - **No replacement filter changed.** Every filter now covers whole partitions, so it covers whole files, and compaction can't mix partitions.
  - **A guard (`ensure_rejected_rows`, `jobs/pipeline.py`) stops a run with exit 12 before any write** if the table's current partition spec is not exactly `source`, `period_month` (read through Iceberg's API), or if any data file is still in the old layout.
  - **The existing table is converted once, by a migration** (runbook §3a):
    1. tag the current version;
    2. add the two partition fields (metadata only);
    3. rewrite all data files into the new layout;
    4. check the result.
- **Rejected alternatives:**
  - excluding `rejected_rows` from compaction, which leaves correctness on accidental boundaries;
  - `MERGE`;
  - partitioning by `source` only (ADR-004).
- **Lineage fix found during the tests (`products_for`, `jobs/pipeline.py`).**
  - **The problem.** Each month run records on its snapshots which product catalogue file it joined to (`kk.catalogue_sha256`), copied from the newest snapshot of `products`. Maintenance adds a `replace` snapshot (`rewrite_manifests` / `rewrite_data_files`) with the same rows but without that property. So every month run after a maintenance run recorded an **empty** checksum. No figure was wrong, but the audit trail lost which catalogue was used.
  - **The fix.** `products_for` still reports the current `products` snapshot ID. It now takes the checksum from the newest snapshot in the current history that carries it, stepping back **only across `replace` commits**, which never change data. Any other commit without the property still gives an empty checksum, so a real gap stays visible.
  - **Why it must stay discoverable.** The checksum is how a reader proves which catalogue a run's revenue joined to. Without it, a run after routine maintenance can't be tied to its input.
  - **Limitation (not tested).** If maintenance ever expires the snapshot that carries the checksum, the walk finds nothing and records an empty value again. Expiry keeps the newest 5 snapshots and everything younger than 7 days or tagged.
- **Evidence: `evidence/task94_output.txt`.** It contains:
  - the defect;
  - the `pipeline.py` diffs for `ensure_rejected_rows` and `products_for`;
  - the migration job exactly as executed;
  - the check methods, including the events fingerprint;
  - the result lines of every step below, including the failed attempts.

  **Development copy (`lake.probe`, `--dataset dev`, about 2 %), rehearsal R1–R6.** Two attempts stopped on defects in my own checks, each fixed only after approval:
  - a guard that read the partition spec from `DESCRIBE`, which lists identity partitions differently;
  - a migration check that counted the moving `main` branch as a tag.

  | Step | Run | What it proved | Result |
  |---|---|---|---|
  | R1 full rebuild, new layout | `r20261216T085857Z-b71f86`, 317 s | Table created partitioned; 2 files (clickstream/2026-02 8,242 rows; corrections/no month 7) | PASS: reconciliation balanced; stage results equal to the earlier dev build |
  | R2 maintenance → month 2025-12 | `r20261216T090651Z-a55f61`; `r20261216T090917Z-4151cd`, 143 s | The failing sequence now works | PASS: month and whole-table content 0+0; other months' files unchanged |
  | R3 month 2025-12 → maintenance | `r20261216T091230Z-b2afd0`, 149 s; `r20261216T091551Z-fb0661` | Re-run safety; maintenance after a month run | PASS: reconciliation identical to R2 |
  | R4 maintenance → month 2026-02 (all clickstream rejects) | `r20261216T091815Z-b38af3`; `r20261216T092027Z-9100dc`, 167 s | The reject partition is replaced whole | PASS |
  | R5 maintenance → full rebuild | `r20261216T092349Z-03193f`; `r20261216T092611Z-825445`, 318 s | Full rebuild after maintenance | PASS: every table equal to before (exact row comparison) |
  | R6b old layout → month run | `r20261216T094912Z-a38e1a` | The guard | PASS: exit 12; only `pipeline_runs` changed; no tag changed |
  | R6c migration | `r20261216T095052Z-d961b5` | The migration procedure | PASS: all 8 checks |
  | R6d month 2025-12 after migration | `r20261216T095131Z-52f9d5`, 149 s | Month run on a migrated table | PASS (revealed the lineage gap above) |
  | Lineage: maintenance → month 2025-12 | `r20261216T095631Z-fb22b9`; `r20261216T095910Z-bb29b4`, 153 s | Checksum recorded after maintenance | PASS: `698946d2…` recorded; all content 0+0; stage results equal to R6d |

  **Full history (`lake.kk`, `--dataset history`), K1–K4, each step approved separately.**

  | Step | Run | Result |
  |---|---|---|
  | K1 migration | `r20261216T100447Z-b29f16`, 38 s | **PASS, 8 checks.** 429,502 rows before and after; content 0+0 both ways; partition fields `source`, `period_month`; 0 files in the old layout; 0 files mixing sources or months; the other tables' current snapshots unchanged; earlier tags unchanged; the only new tag is `pre_rejected_partition_20261216`, the way back |
  | K2 maintenance → month 2025-12 | `r20261216T100647Z-c989e3`, 240 s; `r20261216T101108Z-6d449f`, **647 s (10.8 min)** | **PASS.** Compared with the version before the run, **exact row comparison**, 0+0: 321,352 order lines and exports; 6,785,351 events; whole `rejected_rows` 429,502; `correction_list` 1,891; `promotion_performance` 74. Other months' files identical; reference tables untouched; 1,884 corrected lines all with a reason; 42 earlier tags unchanged. Reconciliation (25 rows) and all three stage results identical to the last good December run, `r20261216T052549Z-246045`, from before the defect. Catalogue checksum recorded |
  | K3 maintenance → month 2026-02 | `r20261216T102545Z-77b5da`, 286 s; `r20261216T103046Z-21310c`, **679 s (11.3 min)** | **PASS.** The clickstream reject partition was replaced whole: 429,495 rows (4,849,196 raw = 4,419,701 events + 429,495 identical duplicates). Exact row comparison, 0+0: 209,168 order lines and exports; 4,419,701 events; 429,502 rejected rows; `correction_list` 1,891; `promotion_performance` 74 (4 promotions recomputed, 70 proved identical). Other months' files identical; 43 earlier tags unchanged. No earlier February month run exists on `lake.kk`, so there is no stage-result comparison |
  | K4 full rebuild | `r20261216T104629Z-365e7e`, **1,940 s (32.3 min)**: reference 10.5 s, orders 416.8 s, events 1,192.8 s, promotions 172.5 s | **PASS.** Run log; 9 reconciliation equations (31 rows) balanced; all four stage results equal to the previous full rebuild, `r20261216T022519Z-055be7`. Exact row comparison, 0+0, with the version before the rebuild: products 1,200; promotions 74; `correction_list` 1,891; `order_line_exports` 5,310,290; `order_lines` 5,089,479; `rejected_rows` 429,502; `promotion_performance` 74. **`events`: fingerprint equivalence, see the limitation below.** 44 earlier tags unchanged; `rejected_rows` layout correct; 1,884 corrections with a reason |

  - **Limitation of the K4 `events` check.** For the 107,493,893 events of the full history, the comparison was **not** row by row: an exact comparison of that size wasn't practical in 6 GB. Instead, for each of the 732 days it compared the row count and the sum of a 64-bit hash (`xxhash64`) of every column except the run id. All 732 day entries were equal.
    - **What this shows:** fingerprint equivalence. Every day has the same number of rows, and the same hash total.
    - **What it doesn't show:** a mathematical proof that every row is identical. Two different sets of rows could in principle give the same count and hash sum. That is very unlikely, but not excluded.
    - The month-level events checks in K2 and K3, and all development-copy checks, **were** exact row comparisons.
- **What this does not change.**
  - **The timings were still well over target (as measured on 2026-12-16):** a month run takes 10.8–11.3 min against 3 min, and the full rebuild 32.3 min against 20 (earlier rebuilds 28.7–34.3 min, median 29.3). This repair was about correctness, not speed.
  - The instructor's drills and their post-mortems have not been performed.

## Alternatives considered

### Alternative A: Dynamic partition overwrite (`INSERT OVERWRITE` / `overwritePartitions()`)

- **How it would work:** write the month's rows; Iceberg replaces every partition that appears in the output.
- **Why it is attractive:** standard, short, and needs no explicit predicate.
- **Why rejected:** a partition that is **absent** from the new output isn't replaced. If a month's rejects (or rows) drop to zero after a fix, the old rows stay. That's a silent wrong answer, and exactly what reconciliation is supposed to prevent. An explicit predicate replaces the month even when the result is empty.

### Alternative B: `MERGE INTO` (upsert) per month

- **How it would work:** match on keys; update changed rows, insert new ones, delete missing ones (`WHEN NOT MATCHED BY SOURCE`).
- **Why it is attractive:** it works on any layout, including an unpartitioned table, and touches only changed rows.
- **Why rejected (for the bulk load):** it does a join of the whole month against the table, which is more work than replacing the month's files. Rows that disappeared need the extra `NOT MATCHED BY SOURCE` clause. **[Corrected 2026-12-14, see C-1]** It is **not** needed as a fallback for unpartitioned tables: overwrite-by-filter was accepted on an unpartitioned table (`evidence/probe_iceberg_output.txt` test 2d). It's used anyway for corrections (ADR-001), where only 28 rows change.

### Alternative C: Always do a full rebuild

- **How it would work:** no month command; every run rebuilds two years.
- **Why it is attractive:** one code path, so no risk of a month result differing from a full one.
- **Why rejected:** the brief explicitly requires a single-month command under 3 minutes "without touching the others". A full rebuild also changes every month's snapshot, so the history no longer shows which months actually changed.

### Alternative D: Write-audit-publish with Iceberg branches

- **How it would work:** write all tables on a branch, run reconciliation there, and fast-forward `main` only if it balances. Readers never see an unreconciled state.
- **Why it is attractive:** an all-or-nothing publish *across* tables, which closes the known gap below.
- **Why rejected (for now):** more machinery and more for the on-call person to understand. The brief's guarantees are met per table by atomic commits. It was a candidate for the "one improvement"; **not chosen**: the improvement is the single-writer launcher (`improvement.md`).
- **Status update 2026-12-14 (the original text above is kept as history):**
  - Probes `evidence/probe_iceberg_output.txt` and `evidence/probe_version_reporting_output.txt` corrected one point. Branches do **not** give an all-or-nothing publish *across* tables: `main` is moved table by table.
  - Cross-table consistency comes instead from the single publication-pointer commit. It applies only to report sessions that read through that pointer.
  - This approach (version-aware reporting) is now the decision owner's preferred direction. Its snapshot-ID pinning part is accepted (see Decision history). The rest is not yet accepted.

### Alternative E: Pin report views by tag name (`VERSION AS OF 'run_<id>'`)

- **How it would work:** session views name the run tag instead of the snapshot ID.
- **Why it is attractive:** readable, and it needs no ID lookup. In probe `evidence/probe_snapshot_pinning_output.txt` such a view even kept working in an open session after its tag was deleted.
- **Why rejected:** a tag can be moved. A new session would then read whatever the tag now points at, not what the pointer recorded. The reason the deleted-tag view kept working wasn't established, so the design doesn't rely on it.

### Alternative F: Block reports while a run publishes (a "publishing" flag)

- **How it would work:** reports refuse to start while a flag says publication is in progress.
- **Why it is attractive:** much less machinery.
- **Why rejected:**
  - It relies on every report checking the flag.
  - A crashed run can leave the flag stuck on.
  - Reports already running when publication starts can still see a mixed state.

### Alternative G: Lock row in an Iceberg control table

- **How it would work:** a writer inserts `writer = <owner>`; others check for the row first.
- **Why rejected:** not atomic. Two processes both acquired it with check-then-insert **and** with a conditional `MERGE … WHEN NOT MATCHED THEN INSERT` (`evidence/probe_writer_lock_output_B.txt`, `evidence/probe_writer_lock_output_C.txt` B2, B3). A crashed owner would also leave a stale row.

### Alternative H: Lease lock (owner, expiry, renewal)

- **Why rejected:** after expiry, a slow but living owner may still write, so every commit would need fencing. That's high complexity for a single-container lab, and the file lock releases on the owner's death with no timeout.

### Alternative I: Scheduling rules alone

- **Why rejected as the only control:** nothing enforces it. **Kept** alongside the lock: maintenance is scheduled away from runs, and skips if the lock is busy.

## Consequences

- **What this buys:**
  - A killed write leaves no table half-written: no commit means that table's previous snapshot stays current. There is **no single commit across tables**, so a run killed part-way can leave tables from different runs until it is run again (`runbooks/recovery.md` §2). The leftover files are orphans for the maintenance job.
  - Re-running a month is safe and idempotent.
  - A month's result is defined independently of the other months, so the rubric's "same result as a full rebuild" is testable month by month.
  - A changed column is caught before any numbers are produced.
- **What this costs:**
  - **[Corrected 2026-12-14, see C-1]** The reprocessing method does **not** depend on the partitioning: month replacement was accepted on aligned, non-aligned and unpartitioned layouts (`evidence/probe_iceberg_output.txt` tests 2a–2d). What partitioning may still change is **how much work** a replacement does (dropping whole files vs rewriting files that also hold other months). That is unmeasured and belongs to the layout experiments. **[Refined 2026-12-15, see C-2]** It still matters in one way: month boundaries must be file boundaries, or Iceberg refuses the month write (loudly).
  - The clickstream read for a month must include a margin of later `ingest_date` folders for late arrivals. **Measured and set 2026-12-15 (C-2):** 7 days after the month; observed lag at most 3 days, the re-sent file 6 days. An event outside the window stops the run.
  - A run that dies *between* tables leaves the tables at different runs until the month is re-run. `pipeline_runs` shows the run as `running`/`failed`, and the runbook says to re-run the month.
- **What it costs the client if I am wrong:**
  - If the late-arrival margin is too small, events ingested later than it are missing from a reprocessed month but present in a full rebuild. The equality test catches this before it reaches Nana.
  - **[Corrected 2026-12-14, see C-1]** Iceberg does **not** refuse a filter that isn't aligned to partitions (`evidence/probe_iceberg_output.txt` test 2c), so Iceberg itself won't catch a wrong range. The pipeline's own range validation (see C-1) is what must stop a wrong range loudly. **[Refined 2026-12-15, see C-2]** A filter that splits a data file *is* refused, loudly (seen on `promotion_performance`).
- **Snapshot-ID pinning (accepted 2026-12-14):**
  - *buys* consistent reports while tables are published one by one;
  - *costs* a setup step at the start of every report session (the hadoop catalog doesn't support saved views, `evidence/probe_version_reporting_output.txt` test 7), plus a retention policy for run tags (R1–R4 open);
  - *if I am wrong about retention*, a report session fails loudly ("Cannot find snapshot"). It never shows wrong numbers.
- **Single writer (accepted in principle 2026-12-14):** buys exactly one cooperating writer and automatic release on a crash. Costs a runbook discipline, because the lock is advisory and bypasses are only partly detectable, plus an operator procedure for hung owners.
- **What would make me revisit this:**
  - **[Corrected 2026-12-14, see C-1]** measured replacement cost on the layout the experiments prefer (an unpartitioned or differently partitioned table no longer forces a different method); **[Refined 2026-12-15, see C-2]** A layout whose files straddle month boundaries would make month writes fail loudly and need `MERGE`.
  - measured month reprocessing exceeding 3 minutes (dev 2026-12-15: 143 to 178 s). **This has happened at full scale: 10.2–12.7 minutes** (`runtime_report.md`). The design still holds (the month is correct and isolated); the time goes into whole-history checks in the orders stage, a separate fix not yet built. Update 2026-12-19: the orders step now reads the exports once, and one month run took 7.2 minutes; it still reads all of them.
  - **[Corrected 2026-12-14, see C-1]** the mid-lab change to daily partitions: alignment is not required for Iceberg to accept the replacement (`evidence/probe_iceberg_output.txt`), and a month is a set of whole days anyway. Whether replacement cost stays low across mixed old and new layouts is still to be measured.
  - a writer that must run outside the `spark` container, or the lock misbehaving on the proposed path in later use (it passed V1 on 2026-12-14);
  - Module 5B requirements are out of scope and not assumed.

## What this survives

- **Maintenance before a month run or a full rebuild.** Compaction can no longer mix `rejected_rows` sources or months, and a table still in the old layout stops the run with exit 12 before any write (C-3; dev R2–R6, full history K2–K4).
- Drill 1 (a killed write) and re-runs of the same month. Tested for a month run 2026-12-15 (C-2, V8).
- A missing, damaged or out-of-window raw file for a month run: the run stops before writing (C-2, V6).
- A late re-export of any month: orders are read from all exports and filtered by month.
- A new partition field added mid-lab (old and new layouts coexist; the month predicate covers both).
- Drill 2: an unexpected file schema stops the run with a clear message, and is not absorbed as nulls.
- A new run publishing while a report is open: the report stays on its pinned snapshots (`evidence/probe_version_reporting_output.txt` test 3, `evidence/probe_snapshot_pinning_output.txt` test 8).
- A deleted or moved tag, or an expired snapshot: report setup stops with a clear error instead of reading `main` (`evidence/probe_version_reporting_output.txt` test 5, `evidence/probe_snapshot_pinning_output.txt` test 7).
- A second run or maintenance job started while a launcher-started run holds the lock: it gets "busy" and changes nothing (`evidence/probe_writer_lock_output_B.txt`, `evidence/probe_writer_lock_output_C.txt` C1, C4, C7; tested on `/tmp`. The lock mechanism alone was re-verified on the proposed ext4 path, V1 / `evidence/v1_lock_path_output.txt`).
- A crash after tagging or after the pointer commit: recovery under the lock abandons or completes the run with the pointer intact (`evidence/probe_writer_lock_output_B.txt`, `evidence/probe_writer_lock_output_C.txt` C6). Other crash stages are inferred, not tested (see the single-writer entry).
