# ADR-006: Run the curated-history pipeline with Spark on one machine; don't pay for a cluster (proven to double volume, not at triple)

- **Status:** Accepted (2026-12-16, by the decision owner). Amended the same day with the double-volume measurement (`evidence/task95_output.txt`), and on 2026-12-20 with the triple-volume run (`evidence/task96_output.txt` §26): still no cluster, but the decision now claims only what was proven.
- **Date:** 2026-12-16
- **Decision owner:** the data engineer (me) for the engineering recommendation. Whether to spend money is Nana's decision; this ADR gives her the evidence.

## Context

- **What the brief asks:** "whether distributed processing is justified at this volume and at triple it, tested against at least one single-machine alternative you actually ran". Nana must know "whether she needs to pay for a cluster". There is no cloud budget.
- **The hardware:** every measurement was taken in the provided containers with their pinned limits: the Pandas "laptop" at 2 GB / 2 CPUs, Spark at 6 GB / 4 CPUs (driver memory 4 GB), `local[*]` mode. "Spark on one machine" here means Spark's partitioned engine running on a single computer, not a cluster.
- **Today's volume:** 24 months of history (events fall in 26 calendar months, with a few at each end: 2024-09 and 2026-10); 107.9 M raw clickstream rows (107.5 M events after cleaning) and 5.3 M order export lines; 2.1 GB of Parquet.
- **Single-machine alternative, actually run** (Step E, `work/evidence/task93_output.txt`): Adwoa's Pandas script, unchanged, in the 2 GB container.
  - **Largest scale it survives:** the most recent **21 days** (3.83 M events), in 3 of 3 runs, with peak memory about 2.08 GB, at the ceiling.
  - **It fails at 22 days and above, and on the full history:** killed by the out-of-memory killer, always while loading the clickstream, before any analysis. It reads every file whole (all columns) and concatenates them, so the pieces and the result coexist. Memory grows by about 0.5 KiB per event at peak.
- **Spark, measured:**
  - **The full rebuild** of the whole history succeeds, with every check passing: reconciliation balanced, all 26 months accounted for. On the latest code it takes a **median of 29.2 min** over four runs (23.3, 30.2, 29.1 and 29.4 min; `runtime_report.md`, "Orders-step change"). Before the orders-step change of 2026-12-19: median 29.3 min, then 32.3 and 35.9 min after the mid-lab change.
  - **One month reprocessed:** a median of **7.5 min** on the latest code (7.2, 8.5 and 7.5 min); 10.6 min median before the orders-step change.
  - **Where memory runs short, Spark spills to disk instead of failing:** 16.6 GB spilled in memory and 2.5 GB to disk over the verified build.
  - **The 4 cores are about 96 % busy:** the work is CPU-bound, not waiting on anything.
- **Double volume, measured once** (`evidence/task95_output.txt` §7–§8; `runtime_report.md`, "Scaling"):
  - **The data:** the generator at its maximum, `--scale 2`, produced 216.0 M raw clickstream rows and 10.6 M order export lines.
  - **The rebuild** (run `r20261216T144648Z-4d76e2`) succeeded, with every check passing, in **4,197 s (70.0 min)**: 2.16× the 1× rebuild on the same code (1,940 s).
  - **Orders grew 1.81× and events 2.14×,** but **promotions grew 3.57×** (172.5 → 616.4 s). Its memory spill doubled (7.57 → 14.88 GiB) and its disk spill too (1.82 → 3.66 GiB).
  - **No out-of-memory error.**
- **Triple volume, run once on 2026-12-20: the full rebuild did not complete** (`evidence/task96_output.txt` §26). All four stages wrote and passed their own checks (322.6 M events, 15.3 M order lines), then the 6 GB container ran out of memory while writing the final reconciliation log (exit 137 after 73.8 min). The supplied generator stops at double, so a temporary copy with the limit raised made the data.
- **Targets:** 20 minutes for a full rebuild and 3 minutes for a month. **Neither is met.** The decision was first taken on 2026-12-16 with the earlier, slower timings; the newer ones don't change it.

## Decision

**Keep the pipeline on one machine with Spark, and don't buy a cluster.** This is proven at today's and double volume. **At triple volume it is not yet proven:** the one full rebuild ran out of memory at its last step.

Partitioned processing *is* needed: a tool that holds everything in memory at once fails at 3.6 % of today's events. One machine running Spark is enough.

**What is proven:**
- At today's volume and at double, this is measured.
- At triple, the one run **failed** at its last step. No fix has been tried, so nothing here proves the machine copes with it.

## Alternatives considered

### Alternative A: Adwoa's Pandas script on the laptop (run, measured)
- **How it would work:** as today.
- **Why it is attractive:** no new tools; Adwoa owns it.
- **Why rejected:** measured to fail at 22 days of history.
  - **Estimates, not measured:** the full history would need about 51 GiB (about 54 GB) at its peak (107.5 M events × 0.5 KiB), and triple volume about 150 GiB.
  - **At triple volume** it was run once, unchanged, in the same 2 GB limit: killed for memory after 21 s (exit 137).
  - Even where it runs, its logic has data problems the curated tables fix (`work/data_findings.md`): the event names changed at the storefront migration (`page_view` → `view`, `cart_add` → `add_to_cart`, F-04), so its views and cart adds miss every event from the new layout; it counts every copy of a re-exported order (November 2025 revenue doubles, F-02); and it ignores Finance's corrections.

### Alternative B: a rewritten single-machine job (chunked Pandas, DuckDB or Polars) (not run)
- **How it would work:** read only the needed columns, a month at a time, and aggregate incrementally, or use an engine that streams from disk.
- **Why it is attractive:** probably enough for the per-promotion counts alone, on the laptop.
- **Why rejected:**
  - **It was not built or measured, so no claim is made about its speed or memory.**
  - The deliverable isn't only the promotion counts. It's a curated, corrected, reconcilable history in Iceberg, with single-month reprocessing, Finance's corrections merged, tags and time travel, which Spark already provides here.
  - A second engine would mean two code bases to keep consistent.

### Alternative C: a Spark cluster (several machines, cloud)
- **How it would work:** the same code on a managed cluster with more cores and memory.
- **Why it is attractive:** the run is CPU-bound (96 % busy), so more cores would shorten it, and it would probably meet the 20-minute target. More memory would remove the spill.
- **Why rejected:**
  - There is no cloud budget.
  - The job is a batch that answers a quarterly budget question, rebuilt rarely; a month is reprocessed in 7–9 minutes (10–13 before 2026-12-19). About half an hour on one machine (70 minutes at double volume, measured) doesn't hold up any decision.
  - A cluster also adds operational cost: machines, security and monitoring.

## Consequences

- **What this buys:**
  - no new spending;
  - one engine and one code base;
  - measured behaviour that degrades gracefully: spilling rather than crashing.
- **What this costs:**
  - **Both runtime targets are missed:** a full rebuild takes 23–30 minutes against 20 (four runs, median 29, 2026-12-19 and 20), and a month 7–9 minutes against 3 (three runs); before that 29–36 and 10–13. Stated plainly in `runtime_report.md` and the memo.
  - **At double volume (measured once), a full rebuild takes 70.0 minutes.**
  - **At triple volume (measured once, 2026-12-20): not completed.** The four stages took 68.4 min (reference 8.1 s, orders 584 s, events 3,129 s, promotions 385 s); the run was killed after 73.8 min while writing its final log. The earlier projection of 108–112 min came from older, slower code.
  - **Promotions is the main scaling risk:** it's the stage whose working data no longer fits in memory.
- **What it costs the client if I am wrong:**
  - Triple volume does **not** fit the current settings. The run failed loudly: the launcher recorded exit 137 and released the lock; no table was left half-written. The data tables had all been written, but the run has no reconciliation result, so it counts as failed. The first fix to try is configuration (a smaller Spark driver heap, leaving more of the 6 GB for other memory; untested), then a bigger single machine, before any cluster.
  - The quarterly decision would be delayed by days, not months.
- **What would make me revisit this:**
  - the volume passing double before triple volume has been shown to work;
  - a need for results faster than a nightly batch, for example from the live pipeline in Module 5B;
  - a measured out-of-memory failure at larger volume (**this has now happened at triple volume**: try the configuration fix first, and revisit if it still fails);
  - promotions' time or spill growing faster than measured at 2×, or a full rebuild taking well over two hours;
  - a budget appearing and the 20-minute target becoming binding.

## What this survives

- **Double volume (measured, one run):** a correct full rebuild in 70.0 minutes, without a memory failure.
- **Triple volume (run once): not survived.** All data stages finished, then the run was killed for memory at its last step.
- **A killed or failed run:** no table is left half-written, but a full rebuild commits its tables one after another, so some can be new and others old until it is run again. The month run was tested for a killed write (ADR-002, `evidence/task81_output.txt` V8), and recovery and rollback are verified (`runbooks/recovery.md`).
- **Overlapping jobs:** a second write or maintenance job gets "busy" and changes nothing (single-writer launcher, `evidence/task52_output.txt`).
- **A cheaper tool turning out to handle the promotion counts alone:** the decision still holds, because the deliverable is the curated, corrected and reconcilable history, not only those counts.
- **Missed runtime targets:** they cost minutes on a quarterly decision, not the decision itself.
