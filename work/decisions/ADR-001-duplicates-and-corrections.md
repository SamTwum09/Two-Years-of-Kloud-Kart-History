# ADR-001: Deduplicate on business keys, keep every order-export copy as history, and apply corrections as a separate, tagged "set to" merge without overwriting originals

- **Status:** Accepted (2026-12-16, by the decision owner). The build proved the reconciliation balances at full scale (107,923,388 raw clickstream rows = 107,493,893 events + 429,495 rejects in all 26 months), and the corrections were applied by a tagged merge (1,884 lines). The business rules named below remain working assumptions until their owners confirm them.
- **Date:** 2026-12-14
- **Decision owner:** the data engineer (me) for the technical handling. The business rules inside it are **working assumptions, not confirmed**: Q9 (Finance accepts the latest-export rule), Q14 (clock correction), Q15 (refund rows). See the open business decisions listed in `data_findings.md` ("Could not verify").

## Context

Five things in the exports would distort Nana's promotion numbers if loaded naively. They were found and first measured on the dev-scale history (cohort_1, scale 0.02), which is what the figures in this Context section show. The full-history figures are in "Implementation evidence" below and in `data_findings.md`:

- **Re-sent clickstream file (F-03):** 8,242 events re-sent byte-for-byte in `ingest_date=2026-02-16/part-00001-resend.parquet`. Loaded naively, the funnel for 10–12 February 2026 is inflated.
- **Re-exported month (F-02):** all 4,296 November 2025 order lines were exported again on 2026-01-05. Only `status` and `exported_at` differ, and 563 statuses moved from pending to final. Loading both copies double-counts 4,787,997.47 GHS. Keeping only one copy, without history, loses the status evidence (F-12).
- **Finance corrections (F-09, F-10):** 35 rows. 2 are identical duplicates, 5 refer to order ids that don't exist (1,136.00 GHS of "customer complaint refunds"), and 28 set the discount on app flash-sale lines that recorded zero discount (+2,209.00 GHS).
- **App clock (F-08):** app order times are exactly one hour ahead from March 2025 to April 2026. Promotion windows are two hours long, so this misattributes 719 coded lines (643,814.26 GHS).
- **The brief's requirements:** "Finance's correction list applied, with the ability to show the numbers before and after the correction when an auditor asks". Later, every corrected line must say why. The rubric asks for corrections "merged safely, including the awkward rows" and before/after "shown by time travel".

## Decision

- **Events:** keep one row per `event_id`. Identical copies go to `rejected_rows` as `duplicate_event_identical`. Same id with different content stops the run.
- **Order lines:** load every export copy into `order_line_exports`. `order_lines` holds the copy with the latest `exported_at` per `(order_id, line_no)`. A tie, a change to any money column, or a backwards status move stops the run.
- **Corrections:**
  - Write each month uncorrected (with `discount_ghs_original`).
  - Tag that snapshot.
  - Apply Finance's list with one `MERGE` that **sets** the discount to Finance's value, records `is_corrected` and `corrected_on`, and never touches `discount_ghs_original`.
  - The unmatched and duplicate rows go to `rejected_rows` with a reason and are never applied.
- **App clock:** add `order_ts_utc` and `clock_corrected` beside the untouched `order_ts`. This is controlled by a run parameter, defaulting to on.

## Implementation evidence

Built and tested first on the 2 % development sample (`evidence/task54_output.txt`, `task55_output.txt`, `task61_output.txt`), then run on the full history. The full-history figures come from the verified full build `r20261216T022519Z-055be7` and its reconciliation log (`evidence/task93_output.txt`, Step M section).

- **Duplicates and order history (full history; all equations balanced):**
  - events: 107,923,388 raw = 107,493,893 events + 429,495 identical duplicates, all from the one re-sent file;
  - orders: 5,310,290 export lines (every copy kept in `order_line_exports`) = 5,089,479 current lines + 220,811 copies superseded by the November 2025 re-export.
- **Corrections:**
  - Every run that writes `order_lines` writes it uncorrected, tags that version `pre_corrections_<run_id>`, then applies one `MERGE` that **sets** the discount on the matched lines. `discount_ghs_original` is never touched, and the export history is never corrected.
  - Finance's list reconciles at full scale as 1,891 = 1,884 applied + 2 identical duplicates + 5 unmatched refunds (1,136.00 GHS). The 7 rows not applied are in `rejected_rows`, with reasons.
  - **Effect at full scale:** all 1,884 corrected lines are app lines of `FS2603A` (1,188 orders). The discount rises by 347,582.51 GHS, and net falls by the same amount: 307,125.81 on 1,693 delivered or pending lines, and 40,456.70 on 191 cancelled or returned lines. Measured as `discount_ghs − discount_ghs_original` on the current table.
- **Before/after by time travel** (first demonstrated on the dev sample, `evidence/task61_output.txt`; repeated at full scale on `lake.kk`, `evidence/task96_output.txt` §11: 1,884 lines in 1,188 orders, net 347,582.51 lower, one commit between the tagged and the current version):
  - discount 2,575,744.09 → 2,577,953.09 (+2,209.00);
  - net 117,984,455.60 → 117,982,246.60 (−2,209.00);
  - exactly 28 lines and 4 columns differ.
  
  The same tag-then-merge runs on the full history, and the full-scale time-travel comparison is in `evidence/task96_output.txt` §11: the tagged and current versions differ in exactly the 1,884 corrected lines.
- **Safety:**
  - A re-run gives identical contents.
  - A conflicting duplicate, or a discount above the line's gross value, stops the run before any write.
- **Found while testing:** the first test attempt failed because Spark 4.1 could not plan a `MERGE` whose source still referenced a table read. The source is now built from the collected correction rows. The failed attempt is kept in `evidence/task61_output.txt`.

## Alternatives considered

### Alternative A: Deduplicate events with `dropDuplicates()` on all columns

- **How it would work:** remove rows that are identical in every column.
- **Why it is attractive:** one line of code, and it removes all 8,242 dev duplicates.
- **Why rejected:** the copies sit under different `ingest_date` folders (2026-02-10 vs 2026-02-16), so once that partition value is read they are no longer identical in every column, and which columns to compare becomes an implicit choice. Worse, it would silently *keep both* copies of an event whose content was altered. Keying on `event_id` and comparing business columns turns that case into a loud failure instead of a double count.

### Alternative B: Keep only the latest order export and discard older copies

- **How it would work:** load each line once (latest `exported_at`). No history table.
- **Why it is attractive:** simpler, and one table fewer.
- **Why rejected:** it throws away the only evidence that November's statuses changed (511 pending→delivered). That evidence is what tells Nana that "pending" in every other month is an unresolved snapshot (F-12). It's also cheap to keep: the extra table is about 4% larger than `order_lines` at dev scale (106,023 vs 101,727 rows).

### Alternative C: Load both export copies and let reports pick

- **How it would work:** `order_lines` holds all copies, with an `is_latest` flag.
- **Why it is attractive:** nothing is hidden.
- **Why rejected:** every analyst query must remember the filter, and one forgotten `WHERE` double-counts November (4.79M GHS at dev scale). Correctness shouldn't depend on Adwoa remembering a flag.

### Alternative D: Apply corrections while building the table, in one commit

- **How it would work:** join the correction list during the build, so the table is born corrected.
- **Why it is attractive:** one commit per month, and simpler.
- **Why rejected:** there's no "before" snapshot to time-travel to, which the rubric names explicitly. The before value would survive only as a column. This ADR keeps both the column *and* a tagged snapshot.

### Alternative E: Overwrite the discount (and the app timestamp) in place

- **How it would work:** replace `discount_ghs` and `order_ts` with corrected values.
- **Why it is attractive:** fewer columns.
- **Why rejected:** after snapshot expiry, the original is gone for ever. An auditor's "what did the export say?" then needs the raw files, and a rule later judged wrong (for example Q14) can't be undone from the table.

### Alternative F: Add the correction to the discount ("plus X")

- **How it would work:** treat Finance's value as an adjustment.
- **Why rejected:** the file is titled and worded as the *correct* discount (R3: for example 230.00 = 25% of 919.98). Adding is also not idempotent: a re-run would apply it twice.

## Consequences

- **What this buys:**
  - Every raw row is accounted for. Full history: 107,923,388 = 107,493,893 + 429,495; 5,310,290 = 5,089,479 + 220,811; 1,891 = 1,884 + 2 + 5. Dev sample: 2,165,073 = 2,156,831 + 8,242; 106,023 = 101,727 + 4,296; 35 = 28 + 2 + 5.
  - Re-runs are safe.
  - An auditor gets before and after both as a column and as a time-travel query.
  - Every open business rule can be changed by re-running.
- **What this costs:**
  - An extra history table, and extra columns (`*_original`, `*_raw`, flags).
  - Two commits per month (load, then merge).
  - Tags to manage, and the maintenance job must not expire tagged snapshots.
  - Checks that stop the run could stop a nightly job for a harmless re-export variation.
- **What it costs the client if I am wrong:**
  - If Finance's rule is *earliest* export wins (Q9), November 2025's delivered revenue is overstated by 461,681.10 GHS at dev scale. Changing the rule is a reprocess of November, not a rebuild.
  - If the clock correction is wrong (Q14), 719 app lines fall back outside their promotion windows and 23 lines change month. That's switched by a parameter.
- **What would make me revisit this:**
  - a re-export that legitimately changes money columns;
  - corrections that must be *added* rather than set;
  - Finance asking for correction history (several corrections to one line over time), which would need a corrections history rather than one effective value;
  - full-scale duplicates with conflicting content.

## What this survives

- Running the same month twice, and a full rebuild after a partial run.
- A re-export of any month, provided money columns don't change.
- Snapshot expiry: `discount_ghs_original` stays, and the tagged snapshot is kept.
- The mid-lab "say why" change: `correction_reason` is added as a column and filled from `correction_list.reason`, with no rewrite of history.
- A different answer to Q9, Q14 or Q15: a re-run with a different parameter.
