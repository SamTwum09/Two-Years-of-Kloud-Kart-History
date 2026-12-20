# Improvement beyond the brief: one writer at a time, enforced, with a record of every run

## The problem it solves

- **The risk.** Kloud Kart's history lives in one set of tables, and several things write to them: the full rebuild (23–30 minutes), a month reprocessed (7–9 minutes), the maintenance job, and recovery. Adwoa also works in notebooks against the same storage.
- **What the brief asks:** that a month can be rebuilt "without touching the others" and that the tables survive a killed write. It doesn't ask what happens when **two writers run at the same time**. For example: a month re-run started while the nightly rebuild is half-way, or a maintenance job started while a month is being written.
- **Why that matters here:**
  - The catalog given to us coordinates nothing between separate processes.
  - The obvious fix, a "lock" row in a table, failed when tested: two processes both took it, both with check-then-insert and with a conditional merge (`evidence/probe_writer_lock_output_B.txt`, `evidence/probe_writer_lock_output_C.txt`).
  - Two overlapping writers could leave a month rebuilt from a mix of old and new data, or a clean-up deleting files another run is about to publish. Nobody would notice until a number looked wrong in a budget meeting.
- **Who feels it:**
  - **Nana:** the numbers she takes into the quarterly budget must come from one complete, checked run, never from two runs interleaved.
  - **Adwoa:** she needs to know at once whether she can run something, without needing to know what else is running.
  - **The Module 5B pipeline that will read these tables:** it needs every published version to be whole and traceable to the run that made it.

## What I built

A **launcher** (`work/jobs/launch.py`) that every write goes through: the rebuild, a month, maintenance, recovery and migrations.

1. **One writer at a time.** It takes an exclusive operating-system file lock (`/home/jovyan/lake/locks/kk_writer.lock`) for the job's whole life. A second writer gets **"busy" at once (exit 75) and changes nothing.** It never waits and never queues.
2. **The lock can't be stranded.** The operating system releases it when the job dies, however it dies. So a killed run never leaves the tables locked, and a restart clears it.
3. **Write jobs refuse to start without it.** Each write job checks that a launcher started it and holds the lock (exit 77 otherwise, before Spark starts). Read-only work needs no lock.
4. **A record of every run.** Each run gets a run id, stamped on every table version it commits, and a run record in `/home/jovyan/lake/logs/<run_id>.json` with its start, end, state, exit code and log. `launch.py --status` shows who holds the lock without taking it. `launch.py --stop` stops the right job safely: it checks the process before signalling and stops it gracefully first.

**Tested** (`evidence/task52_output.txt`, `evidence/probe_w4_output.txt`, `evidence/v1_lock_path_output.txt`, `evidence/probe_writer_lock_output_B.txt` and `evidence/probe_writer_lock_output_C.txt`):
- 10 rounds of 8 simultaneous launches: exactly one winner each round;
- "busy" in 0.36 s from a terminal and 0.41 s from a notebook kernel;
- 20 jobs killed outright during commits: 132 table versions, **0 incomplete, 0 missing files** (25 unreferenced files left behind, which the maintenance job's orphan clean-up removes);
- the lock held by the surviving engine process after the launcher itself was killed (no second owner);
- refusals for jobs started without the launcher, or with a forged or copied token.

**In daily use since 2026-12-14:** every write in this project went through it, including all the full-history runs, the month runs, the mid-lab migration, the maintenance runs and the rollback.

## What it is worth to Nana

- **She never gets a figure built from two overlapping runs.** If someone starts a second job by mistake, it says "busy" and does nothing.
- **Every number can be traced.** Each table version names the run that made it, and each run has a record of when it ran, how it ended and what it checked. When a figure is questioned, we can show exactly which run produced it, instead of guessing.
- **Recovery is faster and safer.** The runbook's first step, "is anything still running?", has a one-command answer. A killed job can't leave the tables blocked.
- **For Adwoa:** an immediate, plain answer, "busy, started by run X at time Y", instead of a slow failure or silently mixed results.
- **For Module 5B:** a guarantee that only one process changes the history at any moment, and a run id on every version it reads.

## What it cost

- **Build effort:** one day (2026-12-14). Design and probes of three lock options; the launcher, about 540 lines of Python; automated tests (S0–S12) plus manual tests, and a later fix to how `--stop` records a stopped run (`evidence/task93_output.txt`, unit test 11/11).
- **Running cost:** no new service, no new software, no money. Time overhead per run: not measured separately. The lock is taken once, and the "busy" answer comes back in under half a second (measured inside the container).
- **Limits, stated plainly:**
  - It protects **cooperating** writers only. A notebook that writes directly to the tables, bypassing the launcher, isn't prevented. Only a runbook rule covers that case. A change made that way would show up afterwards as a table version without a run id, but no automatic check for that was built.
  - The token check is an operational safeguard, not a security barrier.
  - A crash in the middle of a table commit was tested by killing jobs outright, 20 times. Other crash points are inferred, not tested.
  - The lock file must never be deleted (runbook §0, ground rules).
  - **Restarting or shutting down a notebook kernel stops a job it launched.** The tests expected the job to keep running, and it didn't. It stops cleanly: the lock is released and no half-written version becomes visible (`evidence/task52_output.txt` S14b–S14c). So don't restart a kernel while it's running a write.
