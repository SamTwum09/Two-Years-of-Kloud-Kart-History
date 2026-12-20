# REHEARSAL post-mortem: full rebuild killed while writing events

**This was a rehearsal, not an instructor's drill.** It ran in the test namespace `lake.probe` on the full history. Full record: `evidence/task96_output.txt` §17. Blameless: it looks at how the system and the runbook behaved, not at who did what.

- **Date:** 2026-12-20 (times in UTC)
- **What was done:** the whole container was killed (`docker compose kill spark`) while a full rebuild was writing the `events` table.

## Timeline

| Time | Event |
|---|---|
| 04:07:18 | Full rebuild `r20261220T040718Z-9c6d38` starts |
| 04:30:05 | Container killed; 186 new `events` data files on disk, no `events` commit |
| after 04:30 | `docker compose exec` fails (`service "spark" is not running`); container started again |
| after restart | `--status` shows FREE and lists the dead run as still `running`; table versions checked |
| 04:31:25 | Recovery: the same command again (`r20261220T043125Z-244e1e`) |
| about 05:01 | Recovery succeeds (exit 0, 1,810 s) |
| after 05:01 | Verified: 31 of 31 reconciliation equations balanced; eight curated tables equal `lake.kk` |

## Effect on Nana's numbers

- **None.** It ran in `lake.probe`; no `lake.kk` table changed.
- **Had it happened on `lake.kk`:**
  - No table would have been half-written. A table changes only when its write is committed, and `events` never committed: readers still saw the previous 107,493,893 rows.
  - The tables would have been **mixed**. `products`, `promotions`, `order_line_exports`, `order_lines`, `correction_list` and the order rows of `rejected_rows` already carried the killed run. `events` and `promotion_performance` did not.
  - The values agreed here only because the input files had not changed. With new input, order figures and promotion results could have disagreed until the recovery finished.

## How it was detected

The failure was caused on purpose, so detection was not tested. **There is no alert.** In a real failure someone has to notice the command ending with an error, or run `launch.py --status`.

## What the runbook got right

- The order of the checks, and the query that shows which tables a failed run changed.
- Recovery by re-running the same command.
- The verification steps after recovery.
- That a killed write leaves files that no reader can see.

## What the runbook got wrong or left out

- It did not say to start the container again, so its first command failed.
- It called the run record "authoritative". After a container kill the record stays `running`, with no exit code, end time or reason in the log.
- It did not say the next run records such a run as `abandoned`.
- Its clean-up step shows no leftover files on the day of the failure: files under one day old are not listed (186 files, 466 MB existed).

## Contributing factors

- A rebuild commits its tables one after another. There is no single commit across tables.
- The launcher cannot write an end record when the whole container dies.
- A killed container was not among the cases the runbook described.

## Actions taken

- 2026-12-20: `launch.py --status` now prints a `STALE` line for a run marked `running` with no live process. A run that
  is interrupted by a signal already gets its end record from the launcher; only a killed container leaves none.

- Runbook updated: §0 (start the container), §1b (record left `running`), §1c (`abandoned`), §2 (mixed tables; this rehearsal), §5 (leftover files).

## Still open

- The 186 leftover files are still in `lake.probe.events`; they can be removed from 2026-12-21 04:30.
- The mixed-table window remains. It is a limitation of the design, not fixed.
- Not rehearsed: killing only the job, killing another stage, killing a month run.
