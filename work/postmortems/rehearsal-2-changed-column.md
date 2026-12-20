# REHEARSAL post-mortem: a new export with a changed column

**This was a rehearsal, not an instructor's drill.** It ran on a throwaway copy of the **development** data (about 2 %). It exercised the raw-file checks only: the pipeline, the launcher and Spark were not run. Full record: `evidence/task96_output.txt` §16. Blameless: it looks at how the system and the runbook behaved.

- **Date:** 2026-12-20
- **What was done:** one new file at a time was placed beside the history, with a column renamed, added, retyped or removed, and once with the usual columns.

## Sequence

1. Copied the development data to a temporary folder; the real data folder was only read.
2. For each case, ran the checks as a full rebuild runs them, and as a run of month 2025-12 runs them.
3. Ran the checks once more on the clean copy (passed), then deleted the copy.

| New file | Full rebuild | Month 2025-12 |
|---|---|---|
| Orders: column renamed, added, retyped or removed (four cases) | stops, exit 10, naming the column | stops, exit 10 |
| Clickstream: column renamed | stops, exit 10, naming the column | not affected: the file holds no events of that month |
| Orders: usual columns, not in the file list | stops, exit 10 | stops, exit 10 |

## Effect on Nana's numbers

- **None.** Nothing was written to any table.
- **Had it happened for real:** the run would have stopped before writing, so the numbers would have stayed at their previous version, not updated with the new export. Reading such a file without the check can silently turn a renamed column into empty values.

## How it was detected

By the raw-file check (`jobs/check_raw_schemas.py`), before anything is read by Spark or written. It names the file, the closest known format and the columns that differ.

## What the runbook got right

- A changed column stops the run; the gate must never be relaxed to let a run through.
- The raw folder is not to be edited.

## What the runbook got wrong or left out

- It marked the case of a **new** file beside the history as proposed and untested.
- Its steps for a change that turns out to be legitimate are still untested.

## Contributing factors

- The column checks cannot see a change of **meaning** under an unchanged name and type, such as a price switching units. In this rehearsal such a file would be stopped only because it is not in the file list. Once a new file is added to the list, the column checks would not catch it.

## Actions taken

- Runbook §6 updated: the new-file cases are marked verified at development scale.

## Follow-up rehearsal: accepting a legitimate change (2026-12-20)

On a temporary copy of the development data and of the code (`evidence/task96_output.txt` §36): a new orders export with
`city` renamed `delivery_city` and ten lines.

1. Unchanged code: refused (exit 10), naming both columns.
2. New format declared, file not in the list: still refused.
3. File added to the list: the gate passed.
4. Full rebuild into `lake.probe`: succeeded; 101,737 order lines (101,727 before, plus 10), cities carried over,
   reconciliation balanced.

What it showed: declaring the format is not enough for orders. `pipeline.py` must also recognise it, read it and map the
column; the runbook now says so. The temporary code was not kept.

## Still open

- Not rehearsed: the same cases through the real pipeline command on the full history.
- The unit-change blind spot above is not fixed.
