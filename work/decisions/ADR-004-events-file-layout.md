# ADR-004: Keep zstd compression, and evolve the events table to daily partitions for new data, leaving the monthly history unrewritten

- **Status:** Accepted (2026-12-16). The decision owner chose daily partitions for new data over Alternative A, and Step C applied the change to `lake.kk` and passed its tests (`work/evidence/task93_output.txt`, Step C).
  - **Amended 2026-12-16: `rejected_rows` partitioned by `source` and `period_month`** (Decision item 4 and "Why `rejected_rows` is partitioned" below). The decision owner approved it after a defect found on `lake.kk` (ADR-002 C-3). It was rehearsed on the development copy, applied to `lake.kk` and tested there (K1–K4, ADR-002 C-3).
- **Date:** 2026-12-16
- **Decision owner:** the data engineer (me). No business rule is involved.

## Context

- **What the brief requires:**
  - Part-way through, Adwoa's questions move to "the last 90 days, by day and by category". The change must land on the existing tables without rebuilding two years of history.
  - The Module 5B live pipeline will read these tables.
- **What the rubric requires (File layout):**
  - small files, compression and partitioning compared with real measurements of file counts, bytes scanned and runtime;
  - the chosen layout matches how Adwoa and Module 5B will query;
  - its trade-offs are stated.
- **The layout of `lake.kk.events` when this decision was made (before the change):** partitioned by `months(event_ts)`, zstd Parquet. That's 37 files over 26 months, median 55.6 MB; 107,493,893 rows, 1.92 GB.
- **What was measured (Step B, `work/evidence/task93_output.txt`):**
  - three layouts of the same full history: the current table read in place, plus two copies in `lake.probe`;
  - three queries, each with one warm-up and 3 timed runs;
  - every layout gave the same answer to every query.

| Layout | Files | Total size | Median file |
|---|---|---|---|
| month + zstd (layout at the time) | 37 | 1,918.5 MB | 55.6 MB |
| day + zstd | **732** | 1,787.6 MB | **2.4 MB** (max 5.9) |
| month + snappy | 37 | 2,639.2 MB (**+38 %**) | 76.9 MB |

| Query | month + zstd: bytes scanned / median time | day + zstd | month + snappy |
|---|---|---|---|
| Q1: Adwoa, last 90 days by day × category | 294.6 MB / 3.32 s | 269.0 MB / 3.06 s | 405.1 MB / 2.13 s |
| Q2: one promotion day (BLACKFRI25) | 83.9 MB / 0.28 s | **5.9 MB** / 0.19 s | 115.8 MB / 0.27 s |
| Q3: a recent 7-day read | 97.4 MB / 0.48 s | **20.0 MB** / 0.25 s | 134.9 MB / 0.61 s |

**How bytes scanned was measured.** It is the size of the data files Iceberg plans to read after partition and file min/max pruning, taken from the table's `files` metadata. The rows Spark read, from the event log, equal the rows in those files. Spark's own "Bytes Read" metric reported about 0 for Iceberg scans, so it isn't used.

## Decision

1. **Compression: keep zstd** on every curated table.
2. **Partitioning: evolve `events` from `months(event_ts)` to `days(event_ts)` for data written from now on.** This uses Iceberg partition evolution: the two years already written stay in their monthly files, and nothing is rewritten.
3. **The other nine curated tables keep the layout below:**
   - the two order tables are partitioned by month;
   - `rejected_rows` is partitioned by `source` and `period_month` (item 4);
   - the six other small tables are unpartitioned;
   - all use zstd;
   - small files are compacted by the maintenance job.
4. **`rejected_rows`: identity partitions on `source` and `period_month` (2026-12-16).** Every replacement the pipeline makes on this table then covers whole files, and compaction can no longer merge rows of different sources or months into one file.

5. **No partitioning or sort order by category** (Alternative D). Adwoa's "by category" is served by grouping inside the day partitions; her 90-day day × category query (Q1) reads 269.0 MB in 3.06 s on the daily layout.

### Layout of every curated table

**Read on 2026-12-16 from each table's current Iceberg metadata file, without Spark:** the partition specs, the default spec, the table properties and the current snapshot's file, row and byte totals.

**Compression: three separate pieces of evidence.**
- **Table property (observed on all 10 tables):** `write.parquet.compression-codec = zstd`. This is what the "Compression" column below shows.
- **Data-file footers (a sample, not every file):** the codec in the Parquet footers of the first 40 files by path in each table's data folder, drawn from any snapshot. That makes **340 of the 5,392 files on disk**: all 10 files for `products` and `promotions`, and 40 for each other table. Every sampled file is ZSTD. **The current snapshots' files were not specifically checked:** listing them without Spark needs a reader for Iceberg's manifest files, and none is installed.
- **Where the property came from (inference):** our code sets no compression property (checked in `jobs/`). The value is presumably Iceberg's own default, written when each table was created. That is an inference from the observed property, not something observed directly.

| Table | Partitioning (current spec) | Compression (table property) | Current files / rows / size | Why this layout | Measured? |
|---|---|---|---|---|---|
| `events` | `day(event_ts)`; files written before Step C keep `month(event_ts)` (spec 0) | zstd | 66 / 107,493,893 / 1,908.7 MB | Adwoa's 90-day and day-level questions; this ADR | **Yes:** the three-layout comparison above (files, bytes scanned, query time) |
| `order_lines` | `month(order_ts_utc)` | zstd | 24 / 5,089,479 / 137.9 MB | One month is rebuilt on its own and must stay a file boundary (ADR-002); revenue is read by promotion window and month | **No:** descriptive only |
| `order_line_exports` | `month(order_ts_utc)` | zstd | 24 / 5,310,290 / 109.8 MB | Same as `order_lines`: every export copy, rebuilt per month (ADR-002) | **No:** descriptive only |
| `rejected_rows` | `source`, `period_month` (identity), since 2026-12-16; before that none | zstd | 2 / 429,502 (after the migration and after the K4 rebuild); 1 / 429,502 / 16.7 MB before | Its replacements must cover whole files (below) | **Yes, for correctness, not speed:** before and after the migration, and month runs and a full rebuild after maintenance (ADR-002 C-3) |
| `correction_list` | none | zstd | 1 / 1,891 / 0.1 MB | Small; one list | **No.** Compaction 200 → 1 (Step D) |
| `reconciliation_log` | none | zstd | 1 / 313 / < 0.1 MB | Small; appended per run | **No.** Compaction 80 → 1 (Step D) |
| `pipeline_runs` | none | zstd | 1 / 48 / < 0.1 MB | Small; appended per run | **No.** Compaction 46 → 1 (Step D) |
| `promotion_performance` | none | zstd | 1 / 74 / < 0.1 MB | 74 rows; written by the full build; a month run replaces only the affected promotions' rows | **No.** Compaction 57 → 1 (Step D) |
| `products` | none | zstd | 1 / 1,200 / < 0.1 MB | Reference data | **No** |
| `promotions` | none | zstd | 1 / 74 / < 0.1 MB | Reference data | **No** |

**Notes:**
- **When the figures were read.** The table was read before the 2026-12-16 repair. Since then:
  - `rejected_rows` holds 2 files, read after the migration and again after the K4 full rebuild;
  - the K4 full rebuild wrote every month of `events` in the daily layout (732 days, 107,493,893 rows; see "A consequence found while testing" below);
  - the other tables' file counts and sizes were **not** re-read.
- **Only `events` was benchmarked.** It holds about 88 % of the curated bytes (1,908.7 of about 2,174 MB). The order tables' monthly layout follows from ADR-002 and was **not** compared against alternatives. At 110–140 MB in 24 files, a full scan of either is small next to `events`.
- **The small tables:** partitioning tables of a few hundred thousand rows or fewer would only add files, with one exception, `rejected_rows` (next section). Their risk is many tiny files from repeated appends, which the maintenance job (`jobs/maintain.py`) compacts.
- **Files on disk outnumber the current files** (for example, 977 events files on disk against 66 current). They are expected to belong to older snapshots, kept by tags such as `history_build_20261216` and `pre_step_c_20261216` and by the 7-day retention. The Step D orphan check found 0 unreferenced files on `lake.kk`. It was not repeated after the later runs that day (Step E, K4), so the count of unreferenced files since then is unknown until `maintain.py` is run again.

### Why `rejected_rows` is partitioned by `source` and `period_month` (added 2026-12-16)

**How the table is written.** Each stage replaces only its own rejects, with one atomic overwrite-by-filter (ADR-002):

| Run | Filter |
|---|---|
| events stage, month run | `source = 'clickstream' AND period_month = 'M'` |
| events stage, full rebuild | `source = 'clickstream'` |
| orders stage, month run | `(source = 'orders' AND period_month = 'M') OR source = 'corrections'` |
| orders stage, full rebuild | `source IN ('orders', 'corrections')` |

**Why the boundaries matter.** Overwrite-by-filter can only remove **whole data files**. A file holding rows on both sides of the filter makes Iceberg refuse the commit ("Cannot delete file where some, but not all, rows match filter"; ADR-002 C-2).
- **While unpartitioned,** the table met that condition only by accident: each write produced files of one source and one month.
- **The maintenance job's compaction** merged them into one file holding clickstream rows (2026-02) and correction rows (no month). After that, every month run and the full rebuild were refused (ADR-002 C-3).

**With identity partitions on `source` and `period_month`:**
- **Every filter above covers whole partitions,** so it covers whole files.
- **Compaction never merges files across partitions,** so the condition holds after any maintenance run.
- **Rows with no `period_month`** (the 7 rejected corrections) form their own partition, `period_month = null`. This was checked on the development copy and on `lake.kk`.
- **A guard in the pipeline** (`ensure_rejected_rows` in `jobs/pipeline.py`) stops a run with exit 12 before any write if the table is not on this layout, or still holds files from the old layout (runbook §3a).

**Cost:** one more partition per source and month that holds rejects. Today that is 2 files: clickstream/2026-02 (429,495 rows) and corrections/no month (7 rows). Most months hold no rejects, so they add no files.

**Alternatives for this table:**
- **`MERGE` instead of overwrite.** It would work on mixed files, because it rewrites them. Rejected because replacing a whole slice by `MERGE` also needs a delete of rows the run no longer produces. That is a larger change to every stage, and each run would rewrite the shared file. Not tested.
- **Excluding `rejected_rows` from compaction.** Rejected: it leaves correctness depending on how files happen to be written.
- **Partitioning by `source` only.** Rejected: a month run's clickstream filter also names the month.

## Alternatives considered

### Alternative A: keep monthly partitions, change nothing
- **How it would work:** the layout stays as it is.
- **Why it is attractive:**
  - no small files;
  - nothing new to test;
  - Adwoa's 90-day query is already about 3 s and gains only about 9 % fewer bytes from daily partitions. A 90-day window covers whole months, so monthly pruning already skips most of the history.
- **Why rejected:**
  - Reads of a day or a week scan 5–14× more data than they need: 83.9 MB vs 5.9 MB for one day, 97.4 MB vs 20.0 MB for a week. That's the read pattern of "by day" questions and of a pipeline reading recent data.
  - It doesn't apply the partition change the mid-lab requirement and the rubric expect.
  - **This is a close call.** At today's size the time difference is under 0.3 s per query.

### Alternative B: rewrite the whole history into daily partitions
- **How it would work:** rebuild `events` with `days(event_ts)`; the "day + zstd" copy above is exactly that.
- **Why it is attractive:** every query, old or new, benefits from day pruning.
- **Why rejected:**
  - the brief rules out rebuilding the history for this change;
  - it turns 37 healthy files into 732 files of about 2.4 MB;
  - the gain on Adwoa's main query is small (3.32 → 3.06 s).

### Alternative C: switch to snappy compression
- **How it would work:** set `write.parquet.compression-codec = snappy`.
- **Why it is attractive:** faster to decompress. Adwoa's 90-day query was the fastest on snappy (2.13 s vs 3.32 s median).
- **Why rejected:**
  - 38 % more storage (2.64 GB vs 1.92 GB) and 38 % more bytes scanned for every query;
  - no gain on the short-window queries (Q2 equal, Q3 slower: 0.61 s vs 0.48 s);
  - the Q1 difference rests on 3 timed runs, and zstd's worst run (5.24 s) shows run-to-run noise of the same size.

### Alternative D: also partition (or sort) `events` by category
- **How it would work:**
  - **Partitioning:** add `category` as a second partition field: `days(event_ts), identity(category)`.
  - **Sorting instead:** keep day partitions and write each day's file sorted by `category`, so the Parquet statistics let a reader skip the other categories inside the file.
- **Why it is attractive:** Adwoa's questions are "by day and by category", and a flash sale covers one category. A query about one category on one day could skip most of that day's data.
- **Why rejected:**
  - **Her main query wouldn't gain:** Q1 groups *all* categories over 90 days, so it must read every category anyway. Partition pruning by category only helps queries that filter to one category.
  - **The files would get smaller still:** there are 4 categories plus events without one (6,724,517 rows). That gives about 3,660 day × category partitions instead of 732.
    - Median file size would fall from 2.4 MB to roughly 0.5 MB. That's an estimate from these counts: categories aren't evenly sized, so it wasn't measured.
    - It's the small-files problem this ADR otherwise avoids, and it would make full rebuilds write about five times as many files. Writing 732 instead of 37 files already cost about +109 s (`runtime_report.md`).
  - **Single-category, single-day reads are already small on the daily layout:** a whole promotion day is 5.9 MB, read in 0.19 s (Q2).
  - **The sort-order variant** would avoid the extra files. **It was not built or measured,** so it isn't adopted on reasoning alone.
- **What would make me reconsider:** Adwoa or Module 5B regularly querying one category over long periods, which a measured sort-order test would then evaluate first.

## Consequences

- **What this buys:**
  - short-window reads (a day, a week, the recent data a downstream pipeline reads) scan 5–14× fewer bytes;
  - "by day" questions line up with the partitioning;
  - the history is not rewritten, so its verified state and tags stay as they are.
- **What this costs:**
  - **Small files.** A day of events is only 2–6 MB of zstd Parquet, far below the size Parquet reads best, and it adds about 365 files a year. If new data arrives in several writes a day, there will be several tiny files per day until compaction merges them. Compacting within a day (the table-maintenance job, Step D) keeps it to about one file per day. It can't merge across days.
  - **Two partition specs** in one table. Old months are pruned by month, new data by day. That's normal Iceberg behaviour, but anyone reading the table metadata must know it.
- **What it costs the client if I am wrong:**
  - mostly metadata and planning overhead from many small files, which grows slowly;
  - the change can be reverted for future data with another partition evolution, again without rewriting.
- **Tested in Step C (2026-12-16):**
  - **Applied** to `lake.kk` by partition evolution (run `r20261216T052320Z-6f2fd1`): metadata only; the events version was unchanged by it, and no history file was rewritten.
  - **Month reprocessing still works:** month 2025-12 on the evolved table (run `r20261216T052549Z-246045`, 632 s, the same as before the change) left the month identical to the version before it (6,785,351 events). It now sits in 31 daily files; the other 25 months stay in their 35 monthly files, unchanged. Reconciliation balanced.
  - **A full rebuild still works** on an evolved table (rehearsed at dev scale in `lake.probe`, run `r20261216T051753Z-38bfe9`).
- **A consequence found while testing:** a full rebuild (`--stage all`) writes every month with the current spec, so after a rebuild the whole history is in daily partitions (about 730 small files). Monthly files only survive while the history isn't rebuilt. Recovery by rebuild is therefore correct, but it leaves the small-file layout of Alternative B. The maintenance job (Step D) must compact within days.
- **A second consequence, found applying maintenance to `lake.kk` (2026-12-16):** Iceberg's compaction always rewrites files written under an older partition spec into the current one, whatever their size. The first maintenance run turned the 35 monthly history files into 701 daily files (data identical). It was rolled back to the pre-maintenance version, and `maintain.py` now **skips compaction on a table that still holds older-spec files** (`--migrate-layout` allows it deliberately). The monthly history therefore stays until someone chooses to migrate it, or a full rebuild rewrites it.
- **Confirmed by the K4 full rebuild of `lake.kk` (2026-12-16, run `r20261216T104629Z-365e7e`):** the whole `events` history is now in daily partitions (732 days, 107,493,893 rows). Its content is fingerprint-equivalent to the version before the rebuild (ADR-002 C-3). The rebuild wrote **732 files**, against 37 for the last rebuild in the monthly layout (Iceberg snapshot summaries).
- **The full-rebuild cost of daily partitions, measured once (`evidence/task94_output.txt` §8, `runtime_report.md`):**
  - K4 took 1,940 s, against the 1,755 s median on the earlier, monthly-layout code.
  - **The events stage took +139 s.** Of that, about **+109 s** is the write (303 against 227 s) and the shuffle before it (374 against 341 s, the same 9.8 GiB).
  - **Promotions took +34 s,** running 151 more read tasks for the same records.
  - Inputs and Spark settings were the same.
  - **It is a single run,** so the size of this cost is not yet established. It doesn't change this decision: the layout serves Adwoa's day and week reads (5–14× fewer bytes).
  - **Month runs are not affected measurably** (632 s after the change, 633–637 s before).
- **What would make me revisit this:**
  - Adwoa's queries moving back to whole months or years;
  - the file count growing faster than compaction keeps up;
  - a measured slowdown in the month run on the evolved table (none so far: 632 s against 633–637 s before);
  - the cost of a rebuild's all-daily layout proving significant (one measurement so far: about 2–3 minutes per full rebuild, above).

## What this survives

- **A full rebuild:** it writes every month in the daily layout (rehearsed in `lake.probe`, Step C, all checks PASS).
- **Reprocessing one month after the change:** December 2025 rebuilt into 31 daily files, identical content, the other 25 months untouched, 632 s (Step C).
- **Maintenance followed by month runs and a full rebuild:** with `rejected_rows` partitioned, December 2025, February 2026 and a full rebuild all succeeded after maintenance on `lake.kk` (ADR-002 C-3, K2–K4).
- **The maintenance job:** it leaves the older monthly files alone unless `--migrate-layout` is passed (Step D; dry run verified), so the history is never rewritten by accident.
- **Rollback:** the tag `pre_step_c_20261216` and the runbook's rollback (§4b, verified on `lake.kk.events`).
- **Triple volume (file size is an estimate; not measured):** a day's file would be about three times larger, a median of about 7 MB, which is still a sensible file size. One-day and one-week reads stay pruned to the days asked for.
