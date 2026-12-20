# Runtime report

All figures come from real runs recorded in `work/evidence/` (mainly `task93_output.txt`, `task92_output.txt` and, for the runs after 2026-12-16 10:00, `task94_output.txt`; the adaptive-execution test and the double-volume run: `task95_output.txt`; the orders-step change of 2026-12-19: `task96_output.txt` §13). Where a figure is an estimate, it says so.

## Target

| Target (brief) | Result |
|---|---|
| Full rebuild of the curated history in **under 20 minutes** | **Not met. Median 29.2 min** on the latest code (four runs: 23.3, 30.2, 29.1 and 29.4; "Orders-step change"). Before that change: median 29.3 min before the mid-lab change; 32.3 and 35.9 min after it (Spark's default settings); 34.6 min with most other applications closed. At double volume: 70.0 min (one run, before the change, "Scaling") |
| One month reprocessed in **under 3 minutes**, without touching the others | **Not met** on time (**7.2, 8.5 and 7.5 min** on the latest code, three runs; 10.2–12.7 min before the orders-step change). **Met** on "without touching the others": every run before the change verified; after it, content equals `lake.kk` (data files of other months not compared again) |
| Where and why the single-machine (Pandas) baseline fails, with peak memory and the largest scale it survives | Fails above **21 days of history** (3.8 M events) at about **2.08 GB** peak, while loading |

## Method

- **Labels used below.** **E6** = the code after tuning experiment 6 (the code before the mid-lab change). **K4** = the first full-history rebuild on the current code (`r20261216T104629Z-365e7e`, `task94_output.txt` §6). **T2, T5** = the tuning steps in "Before / after" (T5 is the adaptive-execution test). Outside "Orders-step change", "current code" means the code of 2026-12-16, before that change.

- **Hardware / container spec.** Only the provided containers with their pinned limits:
  - **Spark:** 4 CPUs, 6 GB, Spark 4.1.2 `local[*]`, driver memory 4 GB, Iceberg 1.11.0. Spark defaults: 200 shuffle partitions, adaptive query execution on, 64 MB advisory partition size.
  - **Pandas "laptop":** 2 CPUs, 2 GB (`mem_limit` = `memswap_limit` = 2g; cgroup limit 2,147,483,648 bytes checked inside the container).
  - Host: Windows 11, Docker Desktop. No limit was raised for any measurement.
- **Units of data size.** Two units appear, from two read-outs of the same event logs. The table in "The same job in Spark, with UI evidence" and the stage 379/382/338 figures under it are **GB = 10⁹ bytes**, computed from the event log (`task93_output.txt` Step E). **The Spark UI, and the screenshots below, show GiB** (10.55 GB = 9.8 GiB; 8.37 GB = 7.8 GiB). Every other shuffle and spill figure (the K4 comparison, T5, the double-volume table) is **GiB = 2³⁰ bytes** (`task94_output.txt` §8, `task95_output.txt`; those files print GiB with the label "GB"). 1 GiB = 1.074 GB, so the same 10.55 GB shuffle appears as 9.8 GiB.
- **What was timed, from which event to which event.**
  - **Full rebuild and month runs:** the launcher command, end to end. That covers the raw-schema gate, Spark start-up, every stage, every pre- and post-write check, the writes, reconciliation and the run log. Verification of the result was run separately and isn't timed.
  - **Pipeline stages:** each stage's own measured seconds (`STAGE RESULT`).
  - **Pandas:** the wrapper's wall clock around Adwoa's unchanged script. Peak memory is the script's own peak RSS plus the container's cgroup `memory.peak`; a kill is recorded from cgroup `memory.events` (`oom_kill`).
- **Runs, warm or cold, and which figure is reported.**
  - **Full rebuild:** 1 warm-up plus 3 measured runs, all in `lake.probe`, each a full rebuild. The median of the measured runs is reported.
  - **Month 2025-12** (the largest month): 1 cold run (a fresh Spark session; the operating system's file cache was not cleared) plus 3 warm runs. The median of the warm runs is reported.
  - **Single runs** are labelled as such.
- **How to reproduce** (inside the `spark` container, from Git Bash with `MSYS_NO_PATHCONV=1 docker compose exec spark …`):
  - full rebuild: `python /home/jovyan/work/jobs/launch.py /home/jovyan/work/jobs/pipeline.py --stage all --dataset history`
  - one month: `… pipeline.py --month 2025-12 --dataset history`
  - double volume: the generator at `--scale 2` into `/home/jovyan/data/scale2/history`, then `… pipeline.py --stage all --dataset scale2 --namespace probe` (`evidence/task95_output.txt` §3);
  - adaptive query execution off (T5): the same full rebuild with `SPARK_SUBMIT_OPTS=-Dspark.sql.adaptive.enabled=false` set for the run, no code or configuration change (`evidence/task95_output.txt` §3);
  - Pandas: `docker compose --profile baseline run --rm pandas`, with the history windows built as recorded in `evidence/task93_output.txt`, Step E.
- **End-to-end run order, from an empty lake** (Git Bash, in the project folder, prefix each `docker compose exec` with `MSYS_NO_PATHCONV=1`):
  1. **Set up:** copy `.env.example` to `.env`, set `COHORT` and the token, then `docker compose up -d` (`README.md`, "How to run", step 1).
  2. **Generate:** run the full history generator as in `README.md`, "How to run", step 2 (`--out /home/jovyan/data/history`).
  3. **Full rebuild:** `docker compose exec spark python /home/jovyan/work/jobs/launch.py /home/jovyan/work/jobs/pipeline.py --stage all --dataset history`. It checks every raw file against `evidence/raw_history_sha256.txt` first, then builds every curated table and `promotion_performance`. Success is a `PIPELINE RESULT` line, then the launcher's `RELEASED … succeeded; exit 0`.
  4. **One month:** `… launch.py /home/jovyan/work/jobs/pipeline.py --month 2025-12 --dataset history`.
  5. **Maintenance:** `… launch.py /home/jovyan/work/jobs/maintain.py` (dry run), then add `--apply`.
  6. **Check a run:** `… launch.py --status` and the run's record in `/home/jovyan/lake/logs/` (`runbooks/recovery.md` §1).

  The checksum file pins the history generated for `cohort_1`. Another cohort produces different files, so the raw-file gate stops the run until that file is regenerated for the new history.

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Full rebuild, full history (E6 code, Spark defaults) | 3 measured (+1 warm-up, 2,168 s) | **1,755 s (29.3 min)** | n/a (3 runs) | 2,060 s (34.3 min) | **No** (20 min) |
| Full rebuild, same code, during the T2 comparison | 3 | 1,772 s (29.5 min) | n/a | 1,782 s | No |
| One month (2025-12), warm | 3 | **635 s (10.6 min)** | n/a | 637 s | **No** (3 min) |
| One month (2025-12), cold | 1 | 761 s (12.7 min) | — | 761 s | No |
| One month after the mid-lab change (daily partitions) | 1 | 632 s | — | 632 s | No |
| Clean-machine run, fixed code: full rebuild | 1 | 2,075 s (34.6 min) | — | 2,075 s | **No** (20 min) |
| Clean-machine run, fixed code: one month (2025-12) | 1 | 610 s (10.2 min) | — | 610 s | **No** (3 min) |
| **Latest code** (after the orders-step change): full rebuild | 4 | **1,753 s (29.2 min)**; range 1,398–1,810 s | n/a (4 runs) | 1,810 s | **No** (20 min) |
| **Latest code**: one month (2025-12) | 3 | **450 s (7.5 min)**; range 429–510 s | n/a (3 runs) | 510 s | **No** (3 min) |
| One month: other months untouched, content identical to before | 5 | — | — | — | **Yes**, every run |
| Pandas baseline, 21 days of history | 3 | 8 s | — | 9 s | Survives; peak RSS 2,076–2,099 MB |
| Pandas baseline, 22 days or more, and the full history | 1 each | — | — | — | **Killed** (out of memory) |

### Runs on the current code (after the mid-lab change and the `rejected_rows` repair, 2026-12-16)

Single runs on `lake.kk`, each after a maintenance run except the rebuild (`task94_output.txt` §6):

| Run | Run id | Duration | Stages (reference / orders / events / promotions) |
|---|---|---|---|
| One month, 2025-12 | `r20261216T101108Z-6d449f` | **647 s (10.8 min)** | — / 370.3 / 85.1 / 147.5 s |
| One month, 2026-02 | `r20261216T103046Z-21310c` | **679 s (11.3 min)** | — / 384.1 / 99.9 / 160.3 s |
| Full rebuild | `r20261216T104629Z-365e7e` | **1,940 s (32.3 min)** | 10.5 / 416.8 / 1,192.8 / 172.5 s |

**Why the full rebuild took 3 minutes longer than the 29.3-minute median.** A read-only comparison of K4 with the median run, `r20261215T195337Z-b8ea9f` (2026-12-15, `lake.probe`), used their run logs, their Spark event logs and Iceberg's metadata files (`task94_output.txt` §8).

| Stage | Median run | K4 | Difference | Range over 8 runs on the earlier code (from baseline 3 on; baseline 2, 2,060 s, and the warm-up, 2,168 s, are not included) |
|---|---|---|---|---|
| Reference | 9.5 s | 10.5 s | +1.0 s (+10.5 %) | 8.1–9.8 s |
| Orders | 409.1 s | 416.8 s | +7.7 s (+1.9 %) | 352.0–409.1 s |
| **Events** | **1,054.2 s** | **1,192.8 s** | **+138.6 s (+13.1 %)** | **1,048.4–1,079.3 s** |
| Promotions | 139.0 s | 172.5 s | +33.5 s (+24.1 %) | 139.0–169.1 s |
| End to end | 1,755 s | 1,940 s | +185 s (+10.5 %) | 1,694–1,782 s |

- **The runs are not on the same code.** K4 is the **first full-history rebuild with daily `events` partitions** (the mid-lab change, ADR-004). The median run wrote monthly files. So K4 is the first measurement of the current design, not a slowdown of unchanged code.
- **Measured:**
  - **Events written:** 732 files over 732 day partitions, against 37 files over 26 month partitions (Iceberg snapshot summaries).
  - **The events write** took 303.1 s, against 227.4 s; its executor time rose from 898 s to 1,187 s.
  - **The shuffle preparing that write** took 374.1 s, against 340.8 s, with the same 9.8 GiB shuffled.
  - Together these two jobs account for **+109 s of the +139 s** in events. The read and de-duplication jobs each took 3–14 % longer, about +30 s in total.
  - **Promotions** ran 1,414 tasks instead of 1,263 for the same records read. That is consistent with reading `events` from 732 files.
  - **Orders** read 5,089,479 more records, the `correction_reason` work added by the mid-lab change: +7.7 s.
  - **The `rejected_rows` repair** made its write about 2 s *faster* (5.2 s against 7.4 s).
- **The same in both runs:** input volumes (971.3 million event records read, 107,493,893 written), and the Spark settings (no property differed). Spill and the longest task show no material change.
- **Not measured:** other load on the Windows host during K4, and the cost of overwriting a table that holds history and tags. The rebuild on `lake.kk` with the earlier code, which also overwrote, took 1,760 s.
- **What follows:**
  - **No repeated baseline with identical conditions exists for the current code.** The adaptive-execution test (T5, `task95_output.txt`) later added three full rebuilds on the current code in `lake.probe`. The one with default settings took 2,155 s; the four current-code rebuilds range from 1,739 to 2,155 s. Run-to-run variation on this host is several minutes, so the layout's cost can't be separated from it. On the earlier code, too, baseline 2 took 2,060 s (events 1,260.5 s); K4's 1,940 s falls inside that wider range.
  - **Recovering the whole difference would bring the full rebuild back to about 29 minutes,** still about 9 minutes over target. The bulk of the time is the events pipeline itself.
  - **The daily layout barely affects month runs** (632 s after the change, 633–637 s before; 647 s for December after the repair). A month run's time goes into the orders stage's whole-history checks and into promotions. These are separate problems from the full rebuild.

### Clean-machine run: is it the laptop? (`task96_output.txt` §10)

**Question:** are the targets missed because other programs compete with Spark? The host is a laptop processor (Intel i7-10510U, 4 cores / 8 threads, 1.8 GHz base). With the pipeline idle it was 73–86 % busy (chat, browsers, editor).

**Method:** most applications closed, Windows on Best performance, mains power; Spark container limits unchanged; one full rebuild of the full history and one month (2025-12) into `lake.probe` on the fixed code. It was "mostly quiet", not fully clean: one application was reopened during the events stage, and the month run overlapped normal use.

| Run | Wall | Reference / orders / events / promotions |
|---|---|---|
| Full rebuild | **2,075 s (34.6 min)** | 12.9 / 503.1 / 1,132.3 / 168.5 s |
| One month, 2025-12 | **610 s (10.2 min)** | — / 346.2 / 75.8 / 148.9 s |

**Result:**
- **The full rebuild was not faster.** 34.6 min is inside the range of the other full-history runs on the current code (29.0–35.9 min, four runs). So host load doesn't explain the gap to 20 minutes on this machine: the work itself is too heavy for 4 laptop cores.
- **The month was the fastest measured** (10.2 min, against 10.5–12.7 min before), still far above 3 minutes. Most of it is the orders stage's whole-history checks.
- **Same data:** the fixed code's output equals `lake.kk` in every table (run ids excluded; `events` by fingerprint over 732 days and 107,493,893 rows). The comparison was made after the month run, so it also shows a month run equals the full rebuild at full scale.

**What would move the targets further:** the events stage reads the raw clickstream about 8 times (counts and checks in separate passes) and sorts about 9.8 GiB before its write; a month run still reads every order export. Writing events without that sort was tried and **rejected**: the full rebuild ran out of memory and wrote 8,000 small files. Merging the events check passes was built and tested in a copy: identical results, but no clear speed gain, so it was not adopted. In that run the submitted orders and promotions code took 16 % and 26 % longer than in the 23.3-minute run, so single timings on this laptop can differ by a few minutes.

### Orders-step change (2026-12-19, `task96_output.txt` §13)

**What changed:** the orders stage read the 25 exports again for almost every count and check, and kept two tables of over 5 million rows cached for the rest of the run. It now reads them once, keeps the typed columns on disk, takes every per-line check from one pass, and audits the corrections with one join. One pre-write count was removed because the way the current line is picked guarantees it; the read-back after the write still accounts for every row.

**Proof it computes the same thing:** identical tables, stage results and reconciliation rows on development data (full run and month); the same outcome and stop message on clean data and 10 planted problems; on the full history, all eight curated tables equal `lake.kk` after a full rebuild and a month run.

| Run (one each, `lake.probe`) | Before | After | Stages after (reference / orders / events / promotions) |
|---|---|---|---|
| Full rebuild (`r20261219T212119Z-d86a2f`) | 29.0–35.9 min (earlier runs) | **23.3 min** | 7.9 / 212.6 / 939.0 / 106.7 s |
| One month, 2025-12 (`r20261219T214438Z-ba75f8`) | 10.2–12.7 min | **7.2 min** | — / 180.1 / 69.6 / 140.8 s |

- **Orders:** 417 and 503 s in the two recorded full rebuilds with a stage breakdown, 213 s now; 343–450 s in month runs, 180 s now.
- **Events and promotions were also faster in the full rebuild** (939 s against 1,132–1,193 s; 107 s against 169–173 s), although their code did not change. A likely reason is that the old orders stage left its cached tables occupying memory; this was **not tested**, and run-to-run variation on this laptop is several minutes. So the whole gain should not be credited to the change until it is repeated.
- **A second full rebuild of the same code took 30.2 min** (2026-12-20, `r20261220T043125Z-244e1e`, the recovery run of a kill rehearsal, `task96_output.txt` §17; stages 9.2 / 283.4 / 1,206.7 / 173.1 s; all eight curated tables equal `lake.kk`). Every stage was 16–62 % slower than in the 23.3-minute run, and the cause was not investigated. Orders was still well below its old 417–503 s, but the whole-run time falls inside the old 29.0–35.9 min range, so the full-rebuild gain is **not established** beyond "23 to 30 minutes".
- **A third full rebuild took 29.1 min** (2026-12-20, `r20261220T051925Z-012330`, on mains power with Windows set to Best performance; stages 7.8 / 263.7 / 1,180.6 / 162.0 s; all eight curated tables equal `lake.kk`; `task96_output.txt` §18). The median of the three is 29.1 min, about the same as before the change (29.3): **the orders stage is faster, but no whole-run speed-up can be claimed.** Windows' power log shows the 23.3-minute run was on mains and the 30.2-minute run on battery. Power source alone does not explain the spread, since this run was on mains too.
- **From a clean copy** with empty data and lake volumes (2026-12-20, `task96_output.txt` §20): the history regenerated to the recorded checksums, a full rebuild took 29.4 min and a month run 8.5 min, and all eight curated tables equal the original `lake.kk`. A third month run, on `lake.kk` after its clean-up, took 7.5 min and left the content unchanged (§22).
- **After the code tidy-up of 2026-12-20** (formatting and the dataset guard, `task96_output.txt` §25): one full rebuild into the test namespace took 25.1 min and reproduced all eight tables, and one month run took 10.8 min. Neither is included in the medians above.
- **Both targets are still missed.** Double volume and the history-server figures below were not re-measured on this code.

### Where and why the Pandas baseline fails

Adwoa's `analyst_promo_report.py` ran **unchanged**, on the most recent N days of the full history:

| Window | Events loaded | Result | Peak RSS (script) | Container peak |
|---|---|---|---|---|
| 7 days | 1,215,488 | exit 0, 5 s | 816 MB | 774 MB |
| 10 days | 1,711,955 | exit 0 | 1,095 MB | 1,043 MB |
| 14 days | 2,639,134 | exit 0 | 1,503 MB | 1,468 MB |
| 18 days | 3,281,393 | exit 0 | 1,812 MB | 1,763 MB |
| **21 days** (3 runs) | **3,825,903** | **exit 0** | **2,076–2,099 MB** | 2,020–2,047 MB |
| 22 / 24 / 27 / 30 days | — | **SIGKILL, `oom_kill=1`** | ceiling | 2,048 MB |
| Full history (107.5 M events) | — | **SIGKILL** after 33 s | ceiling | 2,048 MB |
| Dev data (2 % scale, 26 months) | 2,165,073 | exit 0, 43 s | 1,541 MB | 1,615 MB |

**Where it fails:** always inside `load_folder()` for the clickstream, before the "loaded" line. It never reaches the analysis.

**Why it fails:**
- It reads **every file whole, every column**, into a list of DataFrames, then concatenates them, so the list and the result are in memory together.
- Text columns are Python objects.
- Memory grows by about **0.50 KiB per event** at peak (memory read in MiB), measured between 10 and 21 days.

**Largest scale it survives:** 21 days, about 3.6 % of the history's events.

**Estimates, not measured:** about 51 GiB (54 GB) for the full history and about 150 GiB at triple volume. Both are far beyond any laptop.

### The same job in Spark, with UI evidence

The verified full-history build (run `r20261216T022519Z-055be7`, 1,760 s, exit 0, all checks PASS) processed **107,493,893 events and 5,089,479 order lines in 6 GB**, 28× the volume at which Pandas dies. Figures from its event log:

| Pipeline stage | Time | Tasks | Shuffle read / write | Spill memory / disk | Task median / max |
|---|---|---|---|---|---|
| reference | 16 s | 28 | 0 / 0 | 0 / 0 | 0.16 s / 1.5 s |
| orders | 399 s | 4,722 | 4.88 / 4.88 GB | 0.67 / 0.05 GB | 0.03 s / 25.2 s |
| events | 1,068 s | 15,471 | 11.60 / 11.60 GB | 8.37 / 0.57 GB | 0.02 s / 76.0 s |
| promotion_performance | 156 s | 1,264 | 3.60 / 1.94 GB | 7.59 / 1.87 GB | 0.01 s / 10.7 s |
| **Whole run** | 1,641 s (Spark) | 21,495 | 20.08 / 18.42 GB | 16.63 / 2.49 GB | 0.02 s / 76.0 s |

**The heaviest stages:**
- **Stage 379:** 360 s, 503 tasks, writes 10.55 GB of shuffle. Its slowest task took 76 s against a median of 0.46 s (164×).
- **Stage 382** (the events write): 232 s, reads that 10.55 GB in 36 even tasks (1.5×).
- **Stage 338:** 123 s, spills 8.37 GB.

**What this shows:**
- **Spark survives because it works in partitions:** when memory runs short it spills to disk (2.5 GB here) instead of being killed.
- **The run is CPU-bound:** the 4 cores were busy about 96 % of the time in the tuning baseline.
- **Uneven tasks come from the raw file packing**, not from skewed joins. Spark puts two or three of the 30 large legacy files (about 1.5 M rows each) into one 128 MB read task. ADR-005 explains why we accept this.

**History-server screenshots of this run** (captured 2026-12-20 from its event log; the code of 2026-12-16, before the orders-step change):

1. Longest stages: 379 (6.0 min), 382 (3.9 min), 338 (2.0 min), with their task counts and shuffle.

![Stages sorted by duration](evidence/screenshots/01_longest_stages.png)

2. Whole-run totals: 21,495 tasks, shuffle read 18.7 GiB and write 17.2 GiB.

![Executors page totals](evidence/screenshots/02_executors_totals.png)

3. Stage 379, skew: median task 0.5 s, longest 1.3 min.

![Stage 379 task summary](evidence/screenshots/03_stage379_skew.png)

4. Stage 382, the events write: even tasks (median 28 s, longest 43 s), 9.8 GiB shuffle read.

![Stage 382 task summary](evidence/screenshots/04_stage382_events_write.png)

5. Stage 338, spill: 7.8 GiB from memory, 546 MiB to disk, without failing.

![Stage 338 spill](evidence/screenshots/05_stage338_spill.png)

**The latest code** (run `r20261220T051925Z-012330`, 29.1 min, after the orders-step change), for comparison: the events shuffle (5.7 min) and write (5.3 min) are still the two longest stages, with the same 9.8 GiB shuffle. Totals: 21,759 tasks, shuffle read 16.8 GiB and write 15.3 GiB (18.7 and 17.2 before the change).

![Latest code, stages sorted by duration](evidence/screenshots/06_latest_code_longest_stages.png)

![Latest code, executors page totals](evidence/screenshots/07_latest_code_totals.png)

### File layout experiments (events, full history; ADR-004)

| Layout | Files | Total size | Median file |
|---|---|---|---|
| month partitions + zstd (before) | 37 | 1,918.5 MB | 55.6 MB |
| day partitions + zstd | 732 | 1,787.6 MB | 2.4 MB |
| month partitions + snappy | 37 | 2,639.2 MB (+38 %) | 76.9 MB |

| Query (median of 3 timed runs after a warm-up; bytes scanned) | month + zstd | day + zstd | month + snappy |
|---|---|---|---|
| Adwoa: last 90 days by day × category | 294.6 MB, 3.32 s | 269.0 MB, 3.06 s | 405.1 MB, 2.13 s |
| One promotion day | 83.9 MB, 0.28 s | **5.9 MB**, 0.19 s | 115.8 MB, 0.27 s |
| A recent 7-day read | 97.4 MB, 0.48 s | **20.0 MB**, 0.25 s | 134.9 MB, 0.61 s |

Same answers in every layout. **Chosen:** keep zstd; daily partitions for new data, applied by partition evolution without rewriting the history. The month run took 632 s afterwards, the same as before.

**Small files, measured on the curated tables** (the maintenance job, Step D):

| Table | Files before → after | Rows |
|---|---|---|
| correction_list | 200 → 1 | 1,891 |
| rejected_rows | 207 → 1 (unpartitioned; since 2026-12-16 partitioned by source and month, 2 files: ADR-004) | 429,502 |
| reconciliation_log | 80 → 1 | 313 |
| promotion_performance | 57 → 1 | 74 |
| pipeline_runs | 46 → 1 | 48 |

Data is unchanged in every table, checked by checksum.

**Small files on `lake.kk` again** (2026-12-20, after later rebuilds): `correction_list` 200 → 1, `promotion_performance` 60 → 1, `pipeline_runs` 5 → 1, `reconciliation_log` 9 → 1; data unchanged.

**Snapshot expiry and orphan clean-up, measured** (the maintenance job `jobs/maintain.py`; `task93_output.txt`, Step D):

| Where | Snapshot expiry | Orphan clean-up | Checks after |
|---|---|---|---|
| `lake.probe` (test, run `r20261216T060149Z-5ce366`, retention 0 days so that expiry has something to remove) | `events`: **33 old data files, 6 manifests and 3 manifest lists deleted**; `pipeline_runs`: 3 manifest lists | A planted 2-day-old unreferenced file in `events` **removed**; afterwards "planted orphan still on disk: 0" | Data, tags and current files unchanged in all 10 tables; tagged versions still readable |
| `lake.kk` (default settings: keep 7 days, the newest 5 snapshots and everything tagged; orphans older than 3 days) | **0 snapshots expired**: every snapshot was under 7 days old or tagged | 0 unreferenced files found | Compaction applied (table above); all checks PASS |
| `lake.kk` (2026-12-20, run `r20261220T071324Z-2ede1a`, keep **4** days, one-off; `task96_output.txt` §21) | **160 snapshots expired: 4,042 data files, 230 manifests and 162 manifest lists deleted** | 0 unreferenced files found | Data and tags unchanged, tags readable in all 10 tables; all eight curated tables have the same content as before |

**What this shows:**
- **On the test copy, expiry and orphan removal deleted exactly what they should, and nothing else.**
- **On `lake.kk`, expiry had nothing to do on 2026-12-16** (everything was under 7 days old). On 2026-12-20 it was run with 4 days to show the effect on the real tables; every tagged version was kept. Orphan clean-up still had nothing to remove there; its effect is shown on the test copy.
- **Expiry limits rollback** to tagged versions and the last 7 days (`runbooks/recovery.md` §4).

### Scaling: today's volume against double (ADR-006)

**Double was measured first;** the supplied generator refuses `--scale` above 2.0. Triple was run later with a temporary copy of the generator (below).

**The run:** the generator at `--scale 2` (same cohort) wrote 9,279 Parquet files, 4.13 GB, in 460 s, into a new folder. One full rebuild of it went into `lake.probe` (run `r20261216T144648Z-4d76e2`), against K4 at 1× (same code). Every check passed:
- every raw file matched its checksum list (`evidence/raw_scale2_sha256.txt`);
- all 9 reconciliation equations balanced;
- the read-back of the written events matched: 215,138,822 rows, after 863,142 duplicates were rejected.

There was no out-of-memory error (`task95_output.txt` §7–§8).

| Stage | 1× (K4) | 2× | Ratio | Spill memory / disk, 1× → 2× |
|---|---|---|---|---|
| Reference | 10.5 s | 11.0 s | 1.05 | 0 → 0 |
| Orders | 416.8 s | 752.7 s | 1.81 | 0.62 / 0.05 → 3.89 / 0.42 GiB |
| Events | 1,192.8 s | 2,549.1 s | 2.14 | 7.88 / 0.54 → 19.95 / 1.20 GiB |
| Promotions | 172.5 s | 616.4 s | **3.57** | 7.57 / 1.82 → 14.88 / 3.66 GiB |
| Outside the stages | 147.4 s | 267.8 s | 1.82 | |
| **Whole run** | **1,940 s (32.3 min)** | **4,197 s (70.0 min)** | **2.16** | |

**What this shows:**
- **One machine still rebuilds double volume correctly, in 70 minutes, without failing.**
- **Orders and events grow roughly in proportion to the volume.**
- **Promotions grows much faster:** 3.57× the time and 3.7× the executor time (648 → 2,371 s). Its working data no longer fits in memory, and its spill to disk doubled. **That is the main scaling risk.**

**Triple volume, run once on 2026-12-20 (`task96_output.txt` §26): the rebuild did not complete.**

| | 1× | 3× | Ratio |
|---|---|---|---|
| Orders | 239.8 s | 584.1 s | 2.4 |
| Events | 1,000.5 s | 3,128.6 s | 3.1 |
| Promotions | 130.2 s | 384.6 s | 3.0 |
| **Whole run** | **25.1 min** | **killed after 73.8 min** | |

- **Same code and limits** for both columns (`--stage all` into `lake.probe`). This code is newer than the code of the 2× table above, so don't compare the two tables' times.
- **What happened:** all four stages wrote and passed their own checks (322.6 M events, 15.3 M order lines). The container then ran out of memory (exit 137) while writing the final reconciliation log.
- **So 6 GB with these settings is not enough at triple volume.** A smaller Spark driver heap might fix it; that is untested.
- **Pandas** on the same data: killed for memory after 21 s.

## Before / after

**Tuning steps on the full history.** Each step changed one thing, was proven equal to the reference build, and then timed. Steps 1–6 are single cold runs unless stated otherwise.

| Query / stage | Before | After | Change |
|---|---|---|---|
| Untuned code, full rebuild | — | **Out of memory** in the events stage after 2,337 s (exit 52) | baseline failure |
| Exp. 1: stop caching the raw events union | OOM | Out of memory again, in the orders stage, after 214 s | not effective alone |
| Exp. 2: also stop caching the raw orders union | OOM | Orders passed (360.6 s); events slow; stopped after 2,724 s | incomplete |
| Exp. 3: persist de-duplicated events to disk only | no complete run | **3,698 s**, first complete build, all checks PASS | first success |
| Exp. 4: keep the JSON payload out of the de-dup sort: shuffle write | 36.0 GB | 28.0 GB | −22 % |
| Exp. 4: sort spill (memory / disk) | 67.0 / 25.1 GB | 0 / 0 | removed |
| Exp. 4: full rebuild | 3,698 s | 3,620 s | −2 % |
| Exp. 5: JSON, hash and ranking only for duplicate candidates: whole-run shuffle | 34.8 GB | 18.4 GB | −47 % |
| Exp. 5: de-duplication shuffle | 17.4 GB | 0.8 GB | −95 % |
| Exp. 5: whole-run task time | 13,095 s | 8,249 s | −37 % |
| Exp. 5: full rebuild | 3,620 s | **2,357 s** | −35 % |
| Exp. 6: no events cache; read-back check of the written snapshot (kept) | 2,357 s (single run) | 2,823 s (single run); repeated baseline median **1,755 s** | single runs vary widely; adopted for robustness (no cache pressure) and the stronger check |
| T2: shuffle partitions 200 → 64 (alternating B–T–B–T–B) | median 1,772 s (3 runs) | 1,770 s, 1,694 s | no measurable difference; tasks −26 %; **rejected, 200 kept** |
| T5: adaptive query execution on → off, current code (alternating OFF–ON–OFF; K4 is a fourth, ON, point) | ON: 2,155 s; K4 1,940 s | OFF: 1,739 s, 2,063 s | **no reliable whole-run difference** (the two OFF runs differ by 324 s); **kept on (Spark default)**, ADR-005 |
| T5: orders / promotions tasks | 4,706 / 1,414 (on: small partitions merged) | 8,593 / 3,337 | +83 % / +136 % tasks with AQE off |
| T5: memory spill, orders / promotions | 0.62 / 7.00 GiB (ON-1); 0.62 / 7.57 GiB (K4) | 0 / 0 | the merged, larger tasks spill; off removes it |
| T5: promotions stage | 198.0 s; 172.5 s (K4) | 155.9 s, 159.4 s | faster with AQE off in both pairs |
| Mid-lab partition change, month run | 635 s (warm median) | 632 s | none |
| 2026-12-19: events written without the pre-write sort (`distribution-mode=none`, fanout writer): full rebuild | 732 event files | **Out of memory** after 1,888 s (events stage 1,277 s); 7,997 event files | **rejected**, never in the submitted code (`task96_output.txt` §14) |
| 2026-12-19: orders stage reads the exports once: orders stage, full rebuild | 417 s and 503 s | 213 s (one run) | about half |
| 2026-12-19: same change, full rebuild / one month | 29.0–35.9 min / 10.2–12.7 min | 23.3 min / 7.2 min (first run each; two more full rebuilds took 30.2 and 29.1 min) | both targets still missed |
| 2026-12-19: events row counts collected during the duplicate search (raw files read 3 times instead of about 8): events stage, full rebuild | 939 s (387 s before the write) | 1,019 s (332 s before the write); whole run 25.9 min | identical results, **not adopted**: no clear gain on a slower run (`task96_output.txt` §14) |

## Caveats

- **A launcher fix came after every timed run** (2026-12-20): `launch.py` now creates the lock folder on a fresh machine. It changes nothing the job reads, computes or writes (`task96_output.txt` §19).
- **Four small code fixes came after every timed run** (2026-12-16, `evidence/task96_output.txt`): promotions now read the current rather than the newest input version, maintenance stops at a failed check, a month run reports month-only counts, and a missing checksum list stops the run. None changes what a full rebuild reads, computes or writes when no rollback has happened; a development-copy rebuild and month run on the fixed code gave the same figures. On the full history, the fixed code was timed once each for a full rebuild and a month ("Clean-machine run"), and its output equals `lake.kk`. The other full-history timings ran on the code before the fixes. A later code-hygiene tidy-up (2026-12-17, no change to what Spark computes) was re-tested the same way: its full-history rebuild took 1,832 s (30.5 min, inside the range above) and its output equals `lake.kk` (`task96_output.txt` §12).
- **Both runtime targets are missed.** Most of the time is real work on 4 busy cores. For one month, orders (180 s on the latest code) and promotions (141 s) dominate, because a month run still reads and checks every order export. Events take about 70 s. The orders-step change reduced this; the targets are still missed.
- **Four full rebuilds and three month runs on the latest code** (2026-12-19 and 20). The full rebuilds range over almost 7 minutes.
- **Few runs on the code of 2026-12-16:**
  - two full rebuilds with default settings (32.3 and 35.9 min), two with adaptive execution off, and one at double volume;
  - one run each for two months;
  - one full rebuild and one month on the fixed code with most other applications closed (34.6 and 10.2 min).

  The 29.3-minute median and tuning steps 1–6 and T2 were measured on the code before the mid-lab change.
- **Few runs:** 3 measured runs per scenario, so p95 can't be estimated and is shown as n/a. Single runs varied a lot: the orders stage alone took 359–525 s on unchanged code. Tuning steps 1–6 are single runs, so only large differences in them are meaningful.
- **"Cold" month run:** a fresh Spark session, without clearing the operating system's file cache.
- **Adaptive query execution** was compared on and off (T5): two runs per setting, at load that differed between runs. That's enough to see what it does to tasks and spill, not to measure a small whole-run effect. Smaller read splits (T4) and a smaller advisory partition size (T3) were planned but not run, by decision, to protect time for Module 5B.
- **Spark peak memory** isn't reported: this event log has no executor memory metrics. Spark's input-bytes metric is unreliable for Iceberg scans, so bytes scanned for the layout comparison come from Iceberg's file metadata (the files planned after pruning).
- **Triple volume** was run once, on data from a temporary copy of the generator with its limit raised (`experiments/make_triple_volume.py`; commands in the README).
  - **Spark:** 2× completed (70.0 min, one run); 3× ran out of memory at its last step (one run).
  - **Pandas:** killed after 21 s at 3×; about 150 GiB would be needed (estimate).
- **The Pandas windows** are the most recent N days of the history. Earlier windows could fit a few more or fewer days, depending on that period's traffic.
