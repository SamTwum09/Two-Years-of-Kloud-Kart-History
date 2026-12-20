# ADR-005: Accept the uneven read tasks caused by the raw file packing, fix uneven work only where it wastes measured time, and keep Spark's adaptive execution with default settings

- **Status:** Accepted (2026-12-16, by the decision owner).
- **Date:** 2026-12-16
- **Decision owner:** the data engineer (me). No business rule is involved.

## Context

- **What the brief requires:** an ADR on "how you dealt with uneven work across tasks". The rubric expects claims about speed to be backed by Spark UI evidence (stages, shuffle, spill, task skew).
- **What "uneven work" means here.** Spark splits each step into tasks, one per slice of data, and runs 4 at a time (4 CPUs). If a few tasks get far more data than the rest, the step can't finish until those slow tasks do.
- **What was measured** (`work/evidence/task93_output.txt`):
  - **Reading the raw clickstream is uneven by construction.** 27 heavy read tasks of 3–5 M rows each carry about 80 % of the scan work. In experiment 6, stage 337 spent 687 of 828 task-seconds on them, and stage 378 spent 1,819 of 2,169. The cause is how the exports are packed (checked read-only on 2026-12-16 from the files' own metadata): the legacy layout (October 2024 – July 2025) is **30 files holding 35.3 M rows**, median 1.54 M rows and 2 row groups each, while the new layout is **9,199 files holding 72.6 M rows**, median 1,339 rows each. Spark packs files into read tasks of up to 128 MB (`spark.sql.files.maxPartitionBytes`, default). A task therefore gets two or three large legacy files (3–5 M rows), while the new-layout tasks hold many tiny files with far fewer rows.
  - **In the verified full-history build** (run `r20261216T022519Z-055be7`, Step E), the heaviest stage (379, 360 s, 503 tasks) has a slowest task of 76 s against a median of 0.46 s (164×). The events write (stage 382, 232 s) funnels 10.55 GB of shuffle through 36 tasks (37 files over 26 months), and those are even (median 27.5 s, max 42.6 s, 1.5×).
  - **The cores were busy about 96 % of the time** in both tuning baseline runs. Spark starts the heavy tasks first, and the small ones fill the other slots around them; the last task of those stages took under 1.2 s. So the unevenness costs little waiting time. Nearly all the time is real work.
  - **No join is skewed:** no join key concentrates the rows. The joins are a small product list broadcast to every task, and the corrections, which are a short list.
  - **Where uneven work really did waste time, it was fixed in code:**
    - Removing the duplicate events sorted every row, including a large JSON copy of the raw record. Experiments 4 and 5 kept that payload out of the sort, then built it only for the few rows that have duplicates. Shuffle fell from 34.8 GB to 18.4 GB, the de-duplication shuffle from 17.4 GB to 0.8 GB, sort spill (67 GB) went to 0, and the run went from 61.6 to 39.3 min, all with identical results (fingerprints equal to the reference build).
    - Fewer shuffle partitions (64 instead of 200, T2): tasks fell 26 %, with no measurable wall-clock gain over five alternating runs. Rejected.

## Decision

1. **Accept the uneven read tasks.** They come from how the source exports are packed, and they don't leave cores idle (96 % busy).
2. **Deal with uneven work only where a measurement shows wasted time,** and fix it in the job's logic, as was done for the de-duplication sort.
3. **Keep Spark's adaptive execution on, with default settings** (200 shuffle partitions, 64 MB target per partition after adaptive merging). No skew-specific settings.
   - **Measured since (2026-12-16, T5, `evidence/task95_output.txt`):** three full rebuilds on the current code, alternating adaptive execution off, on, off. All produced tables equal to `lake.kk`.
   - **Switching it off made no reliable difference to the whole run.** Off: 1,739 s and 2,063 s. On: 2,155 s, and K4 1,940 s. The two "off" runs differ by more (324 s) than off differs from on.
   - **So the default stays.** Alternative E below gives the detail.

## Alternatives considered

### Alternative A: rewrite the raw exports into evenly sized files before processing
- **How it would work:** a pre-step rewrites the large legacy monthly files into smaller files, so every read task gets a similar amount of data.
- **Why it is attractive:** even read tasks, and the 76 s tail disappears.
- **Why rejected:**
  - The raw exports are the evidence of record: we never modify them, and a rewritten copy would add 2.1 GB and a step that must itself be verified.
  - The measured gain is small, because the cores are already about 96 % busy.

### Alternative B: repartition the data straight after reading
- **How it would work:** add `repartition(n)` after the raw read, so later steps see equal partitions.
- **Why it is attractive:** one line of code; downstream tasks become even.
- **Why rejected:** it adds a full shuffle of all 107.9 M raw rows, about as much data as the de-duplication shuffle we spent two experiments removing. The read tasks themselves stay uneven, since the repartition only happens after them.

### Alternative C: smaller read splits (`spark.sql.files.maxPartitionBytes` = 64 MB) or salting the keys
- **How it would work:** cut files into smaller read tasks, or add a random suffix to busy keys so their rows spread over more tasks.
- **Why it is attractive:** the standard tools for skew.
- **Why rejected:**
  - Salting fixes skew in joins and aggregations on a busy key, and we have none.
  - Smaller splits (planned as T4) **could** even out the heavy read tasks: at 64 MB a task would hold about one legacy file instead of two or three, since each file has 2 row groups. They were not run: tuning stopped after T2 showed no gain, and the remaining time went to correctness and recovery work. **Not tested; that is a limitation of this decision.** With the cores already about 96 % busy, the expected gain is small, but it is unmeasured.

### Alternative D: adaptive skew-join handling and custom partition sizes
- **How it would work:** tune `spark.sql.adaptive.skewJoin.*` and `advisoryPartitionSizeInBytes`.
- **Why it is attractive:** Spark splits skewed shuffle partitions automatically.
- **Why rejected:** skew-join handling acts only on skewed joins, which we don't have. The advisory size (planned as T3) was not run, for the same reason as Alternative C.

### Alternative E: switch adaptive execution off (measured, T5)
- **How it would work:** `spark.sql.adaptive.enabled=false`. Every shuffle keeps its 200 partitions, and Spark no longer merges small ones or re-plans joins during the run.
- **Why it is attractive, as measured** (`evidence/task95_output.txt` §6, §8):
  - with it off, nothing spilled in orders or promotions; with it on, promotions spilled 7.00–7.57 GiB and orders 0.62 GiB;
  - promotions was faster with it off in both pairs: 155.9 and 159.4 s, against 198.0 s and 172.5 s.
- **What it costs, as measured:** more, smaller tasks. Orders went from 4,706 to 8,593 tasks, and promotions from 1,414 to 3,337.
- **Why rejected:**
  - **The whole-run effect is within run-to-run noise.** Off took 1,739 and 2,063 s, on 2,155 and 1,940 s. The events stage alone varied by 239 s between the two "off" runs, and the load at the start of the runs differed (0.4 against 3.1–3.6).
  - **Two runs per setting can't show a gain smaller than that,** and the default is the setting Spark is tested and documented with.
  - **Turning it off for the whole job is the wrong scope** for a benefit seen in one stage.
- **Kept as a candidate:** switching it off for the promotions stage alone. Promotions is the stage that grows fastest with volume (3.57× at double volume, ADR-006), and spill is part of the reason. Not built or tested.

## Consequences

- **What this buys:**
  - no extra steps or copies of the raw data;
  - the default, well-understood Spark behaviour;
  - the time spent where measurement showed real waste: the de-duplication change halved shuffle and removed all sort spill.
- **What this costs:**
  - a 76 s slowest task remains in the heaviest stage;
  - the full rebuild still takes about 29 min (median of three runs on the earlier code; 32.3 and 35.9 min on the current code), missing the 20-minute target. Uneven work isn't what stands between us and the target; the volume of real work on 4 cores is. (Update 2026-12-19: an orders-step change brought one rebuild to 23.3 min (two later runs took 30.2 and 29.1 min), so part of the gap was repeated work in our own code; `runtime_report.md`.)
- **What it costs the client if I am wrong:** if the tail does matter, a few minutes per full rebuild. The numbers are unaffected.
- **What would make me revisit this:**
  - more cores, so idle slots during the heavy tail would show up;
  - a new export layout with very large files;
  - a join on a key that becomes concentrated, such as one dominant product;
  - running T3/T4 if the 20-minute target becomes binding;
  - promotions' spill growing with volume (it doubled at 2×, ADR-006): test adaptive execution off for that stage alone (Alternative E).

## What this survives

- **New data:** after the storefront migration, exports arrive as thousands of small files. The large legacy files are fixed history, so the heavy read tasks shouldn't grow with new data (reasoning from the file inventory, not measured).
- **Re-runs:** the task layout and the output files are deterministic for the same input (the events file count was identical across the repeated baseline runs, `evidence/task93_output.txt`; and the 732 events files in each T5 run, `evidence/task95_output.txt`).
- **The mid-lab partition change:** it affects how events are written, not the raw reads where the unevenness comes from.
- **Double volume (measured once, ADR-006):** the rebuild took 70.0 min against 32.3 min. The slowest events task grew from 71.7 s to 94.4 s. The fastest-growing stage was promotions, through spill, not through uneven tasks.
- **Triple volume (projection):** the cores were already 96 % busy, so the proportion of time lost to uneven tasks shouldn't grow. Total time does grow. The one run at triple volume (2026-12-20) finished its stages in 68.4 min and then ran out of memory (ADR-006).
