"""Kloud Kart Module 5A: the single-writer launcher (ADR-002). Every job that WRITES lake.kk runs through it.

    python /home/jovyan/work/jobs/launch.py <job.py> [job args...]   run a write job under the writer lock
    python /home/jovyan/work/jobs/launch.py --status                 who holds the lock (never takes it)
    python /home/jovyan/work/jobs/launch.py --stop <run_id>          verify a run and show what would be stopped
    python /home/jovyan/work/jobs/launch.py --stop <run_id> --yes    ... and stop it (operator procedure, L2)

From a notebook:   import sys; sys.path.insert(0, "/home/jovyan/work/jobs"); from launch import launch
                   launch("/home/jovyan/work/jobs/<job>.py", "arg", ...)

How a run works (design: ADR-002, single writer; improvement.md):
 1. Take an exclusive, NON-blocking flock on config.LOCK_PATH. Busy -> exit 75 at once (never wait),
    showing the owner details (a clue) and the processes that really hold the file.
 2. Write the owner details and a one-time token into the lock file, and a run record
    <LOG_DIR>/<run_id>.json that identifies the job by session id, PID AND start time.
 3. Start `spark-submit <job>` in a NEW SESSION that contains only the job's processes
    (spark-submit -> JVM -> Python driver). The locked descriptor is inherited, so the JVM holds
    the lock too and keeps it if this launcher dies. Job output goes straight to <run_id>.log.
 4. The launcher stays in its caller's process group as a supervisor. SIGINT (Ctrl-C), SIGTERM and
    SIGHUP make it stop the job's session: TERM, then KILL after STOP_GRACE_SECONDS.
 5. After the JVM exits, wait for leftover processes of the job's session (TERM/KILL after a grace
    period), record the outcome, mark the lock file "released", then close the lock.
Exit codes (callers: read the run record for 71):
    0 job succeeded · 64 usage error (nothing ran) · 70 launcher error (check --status: a job may be running)
    71 the job failed with a code that collides with a reserved one: its original code is `job_exit_code`
       in <run_id>.json and in the RELEASED line · 75 busy (nothing ran, no run record)
    129 / 130 / 143 stopped on request (the launcher received SIGHUP / SIGINT / SIGTERM)
    any other non-zero code: the job's own failure (137 = the job was killed by SIGKILL)
    --stop only: 0 stopped or dry run · 78 refused, nothing signalled · 70 session did not empty

Limits (stated, not hidden): flock is ADVISORY and the token check is an operational safeguard, not a
security boundary. A notebook that builds its own SparkSession and writes lake.kk is NOT prevented.
If this launcher is SIGKILLed, the lock is held by the JVM alone and is freed when the JVM exits, even
if a Python process of the job lingers a moment; finding and stopping such a job is `--status`/`--stop`.
"""

import datetime as dt
import fcntl
import json
import os
import secrets
import signal
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from kk import config  # noqa: E402
from kk.spark import (
    all_pids,
    ancestors,
    lock_fd_holders,  # noqa: E402
    locked_holders,
    pidfd_open,
    pidfd_send_signal,
    proc_cmdline,
    proc_info,
)

LAUNCH_PY = os.path.abspath(__file__)
SPARK_SUBMIT_CLASS = "org.apache.spark.deploy.SparkSubmit"
KILL_ROUNDS = 25  # after the TERM grace: KILL rounds, 0.2 s apart, until the session is empty
LEFTOVER_KILL_GRACE_SECONDS = 5  # leftover job processes after the JVM exited: TERM, then KILL after this
STOP_RECORD_MARGIN_SECONDS = 15  # --stop: extra wait for the launcher to write its final record
HELPER_WAIT_MARGIN_SECONDS = 30  # notebook helper: extra wait after an interrupt, on top of the stop grace


def now_utc():
    """The current UTC time, ISO 8601 to the second."""
    return dt.datetime.now(dt.UTC).isoformat(timespec="seconds")


def boot_id():
    """This boot's id: a recorded PID only identifies a process within the same boot."""
    with open("/proc/sys/kernel/random/boot_id") as fh:
        return fh.read().strip()


def say(*parts):
    """Print to the caller; never fail if the caller is gone (e.g. a restarted notebook kernel)."""
    try:
        print("[launch]", *parts, flush=True)
    except (BrokenPipeError, OSError):
        pass


def session_members(sid):
    """proc_info of every live process in session sid."""
    return [i for i in (proc_info(p) for p in all_pids()) if i and i["sid"] == sid]


def protected_sessions():
    """Sessions that must never be signalled: init/tini, Jupyter, and the caller's own."""
    prot = {0, 1, os.getsid(0)}
    for i in (proc_info(p) for p in all_pids()):
        if i and (i["pid"] == 1 or i["comm"] == "tini" or "jupyter" in i["comm"]):
            prot.add(i["sid"])
    return prot


def describe_holders():
    """Processes whose descriptor carries the writer lock (fdinfo), i.e. the real holders."""
    out = []
    for pid in locked_holders():
        i = proc_info(pid)
        if i:
            out.append({"pid": pid, "comm": i["comm"], "sid": i["sid"], "cmd": proc_cmdline(pid)[:100]})
    return out


def read_json(path):
    """A JSON file as a dict ({} if empty), or None if it is missing or unreadable."""
    try:
        with open(path) as fh:
            return json.loads(fh.read() or "{}")
    except (OSError, ValueError):
        return None


def write_json_atomic(path, data):
    """Write JSON to a temporary file, fsync it, then rename it over path: a reader never sees half a file."""
    tmp = f"{path}.tmp"
    with open(tmp, "w") as fh:
        json.dump(data, fh, indent=1)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def write_lock_owner(fd, data):
    """Owner details INSIDE the lock file (written through the locked descriptor; never delete/replace the file)."""
    os.ftruncate(fd, 0)
    os.lseek(fd, 0, 0)
    os.write(fd, (json.dumps(data) + "\n").encode())
    os.fsync(fd)


# ------------------------------------------------------------------ signalling a verified session
def signal_session(sid, leader_start, sig, exclude=()):
    """Send `sig` to every live member of session `sid` that started no earlier than the job leader.
    Each target is pinned with a pidfd and re-checked (same start time, same session) before the signal,
    so a reused PID can never receive it. Returns the PIDs signalled."""
    sent = []
    for m in session_members(sid):
        if m["pid"] in exclude or m["start"] < leader_start:
            continue
        try:
            pfd = pidfd_open(m["pid"])
        except OSError:
            continue  # already gone
        try:
            again = proc_info(m["pid"])
            if again and again["start"] == m["start"] and again["sid"] == sid:
                pidfd_send_signal(pfd, sig)
                sent.append(m["pid"])
        except OSError:
            pass
        finally:
            os.close(pfd)
    return sent


def stop_session(sid, leader_start, grace, exclude=(), log=say):
    """TERM, wait up to `grace`, then KILL until the session is empty. Returns True if it emptied."""
    log(f"sending TERM to session {sid}: {signal_session(sid, leader_start, signal.SIGTERM, exclude)}")
    deadline = time.time() + grace
    while time.time() < deadline:
        if not [m for m in session_members(sid) if m["pid"] not in exclude and m["start"] >= leader_start]:
            return True
        time.sleep(0.2)
    for _ in range(KILL_ROUNDS):
        left = [m for m in session_members(sid) if m["pid"] not in exclude and m["start"] >= leader_start]
        if not left:
            return True
        log(f"still alive after {grace}s, sending KILL: {signal_session(sid, leader_start, signal.SIGKILL, exclude)}")
        time.sleep(0.2)
    return not [m for m in session_members(sid) if m["pid"] not in exclude and m["start"] >= leader_start]


# ------------------------------------------------------------------ run
def run(job, job_args, origin):
    """Take the writer lock (or exit 75 at once), run the job under spark-submit in its own session, echo its log,
    pass signals on as a clean stop, wait for leftovers, write the run record, release the lock. Returns the exit code."""
    if not (os.path.isfile(job) and job.endswith(".py")):
        say(f"usage error: job must be an existing .py file, got {job!r}")
        return config.EXIT_USAGE
    job = os.path.abspath(job)
    config.LOG_DIR.mkdir(parents=True, exist_ok=True)
    fd = os.open(config.LOCK_PATH, os.O_CREAT | os.O_RDWR, 0o644)  # never deleted or replaced
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        owner = read_json(config.LOCK_PATH) or {}
        owner.pop("token", None)
        say("BUSY: another writer holds the lock. Not waiting; no Spark process started.")
        say("owner details from the lock file (a clue only):", json.dumps(owner))
        say("processes that really hold the lock file:", json.dumps(describe_holders()))
        os.close(fd)
        return config.EXIT_BUSY

    run_id = dt.datetime.now(dt.UTC).strftime("r%Y%m%dT%H%M%SZ-") + secrets.token_hex(3)
    token = secrets.token_hex(16)
    me = proc_info(os.getpid())
    record = {
        "run_id": run_id,
        "job": job,
        "args": job_args,
        "origin": origin,
        "state": "starting",
        "start_utc": now_utc(),
        "boot_id": boot_id(),
        "launcher_pid": me["pid"],
        "launcher_start": me["start"],
        "log": str(config.LOG_DIR / f"{run_id}.log"),
    }
    rec_path = config.LOG_DIR / f"{run_id}.json"
    write_lock_owner(
        fd,
        {
            **{k: record[k] for k in ("run_id", "job", "origin", "start_utc", "launcher_pid")},
            "state": "starting",
            "token": token,
        },
    )

    stop = {"sig": None, "deadline": None, "killed": False}

    def on_signal(signum, frame):
        """First signal: ask the job to stop. Second signal: kill it at once."""
        if stop["sig"] is None:
            stop["sig"] = signum
        else:
            stop["deadline"] = 0  # a second signal: KILL at once

    for s in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(s, on_signal)

    env = {**os.environ, config.ENV_RUN_ID: run_id, config.ENV_RUN_TOKEN: token}
    with open(record["log"], "ab", buffering=0) as log:  # the child keeps its own copy of this descriptor
        try:
            child = subprocess.Popen(
                ["spark-submit", job, *job_args],
                pass_fds=(fd,),
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
                env=env,
            )
        except OSError as e:
            say(f"launcher error: cannot start spark-submit: {e}")
            write_lock_owner(
                fd, {"run_id": run_id, "state": "released", "end_utc": now_utc(), "outcome": "launch failed"}
            )
            os.close(fd)
            return config.EXIT_LAUNCHER_ERROR
    leader = proc_info(child.pid)
    sid = child.pid  # start_new_session: the child leads its own session
    record.update(
        state="running", job_sid=sid, job_leader_pid=child.pid, job_leader_start=leader["start"] if leader else None
    )
    write_json_atomic(rec_path, record)
    write_lock_owner(
        fd,
        {
            **{
                k: record[k]
                for k in ("run_id", "job", "origin", "start_utc", "launcher_pid", "job_sid", "job_leader_pid")
            },
            "state": "running",
            "token": token,
        },
    )
    say(f"LOCK ACQUIRED run={run_id} origin={origin} job={os.path.basename(job)}")
    say(f"job session {sid} (leader pid {child.pid}); log {record['log']}; record {rec_path}")

    # supervise: echo the job log, react to signals
    pos, rc = 0, None
    while rc is None:
        rc = child.poll()
        try:
            with open(record["log"], "rb") as fh:
                fh.seek(pos)
                chunk = fh.read()
                pos += len(chunk)
            if chunk:
                sys.stdout.buffer.write(chunk)
                sys.stdout.buffer.flush()
        except (BrokenPipeError, OSError):
            pass
        if stop["sig"] is not None and stop["deadline"] is None:
            say(
                f"signal {signal.Signals(stop['sig']).name} received: stopping job session {sid} "
                f"(TERM, KILL after {config.STOP_GRACE_SECONDS}s)"
            )
            say(f"TERM sent to {signal_session(sid, record['job_leader_start'], signal.SIGTERM)}")
            stop["deadline"] = time.time() + config.STOP_GRACE_SECONDS
        if stop["deadline"] is not None and time.time() >= stop["deadline"] and not stop["killed"]:
            say(f"KILL sent to {signal_session(sid, record['job_leader_start'], signal.SIGKILL)}")
            stop["killed"] = True
        if rc is None:
            time.sleep(0.25)

    # the JVM has exited; leftovers of the job's session must finish before the lock is released
    leftovers = [m for m in session_members(sid) if m["start"] >= record["job_leader_start"]]
    if leftovers:
        say(
            f"JVM exited; waiting up to {config.LEFTOVER_GRACE_SECONDS}s for leftover job processes: "
            f"{[(m['pid'], m['comm']) for m in leftovers]}"
        )
        t_end = time.time() + config.LEFTOVER_GRACE_SECONDS
        while time.time() < t_end and [m for m in session_members(sid) if m["start"] >= record["job_leader_start"]]:
            time.sleep(0.2)
        if [m for m in session_members(sid) if m["start"] >= record["job_leader_start"]]:
            emptied = stop_session(sid, record["job_leader_start"], LEFTOVER_KILL_GRACE_SECONDS)
            say(f"leftover job processes stopped: {emptied}")

    # The job's own code is always recorded. The launcher's exit code must never be mistaken for one of its own
    # meanings (config.RESERVED_JOB_CODES), so a colliding job code becomes 71; see the module docstring.
    job_code = rc if rc >= 0 else 128 - rc  # spark-submit killed by signal n -> 128 + n
    if stop["sig"]:
        code = 128 + stop["sig"]
        outcome = f"stopped by signal {signal.Signals(stop['sig']).name} (job exit {job_code})"
    elif job_code == 0:
        code, outcome = 0, "succeeded"
    elif job_code in config.RESERVED_JOB_CODES:
        code = config.EXIT_JOB_RESERVED_CODE
        outcome = f"failed (job exit {job_code}, a reserved code; launcher returns {code})"
        try:
            if job_code == config.EXIT_SELF_CHECK:
                with open(record["log"], "rb") as fh:
                    if b"[kk self-check] REFUSED" in fh.read():
                        outcome += "; the write self-check refused the job"
        except OSError:
            pass
    else:
        code, outcome = job_code, f"failed (job exit {job_code})"
    record.update(state="finished", end_utc=now_utc(), exit_code=code, job_exit_code=job_code, outcome=outcome)
    write_json_atomic(rec_path, record)
    write_lock_owner(
        fd,
        {
            "run_id": run_id,
            "state": "released",
            "end_utc": record["end_utc"],
            "exit_code": code,
            "job_exit_code": job_code,
            "outcome": outcome,
        },
    )
    os.close(fd)  # releases this launcher's hold on the lock
    say(f"RELEASED run={run_id}: {outcome}; exit {code}")
    return code


# ------------------------------------------------------------------ status (never takes the lock)
def status():
    """Print the lock state (FREE / HELD), its holders and the recorded owner (without the token). Never takes the lock."""
    owner = read_json(config.LOCK_PATH) or {}
    owner.pop("token", None)
    holders = describe_holders()
    openers = [p for p in lock_fd_holders() if p not in {h["pid"] for h in holders}]
    print(f"lock file: {config.LOCK_PATH}")
    print(f"LOCK {'HELD' if holders else 'FREE'}")
    print(f"  holders (descriptor carries the flock, from /proc/<pid>/fdinfo): {json.dumps(holders)}")
    print(f"  other processes with the file open but no lock: {openers}")
    print(f"  owner details in the lock file (a clue only): {json.dumps(owner)}")
    running = []
    for p in sorted(config.LOG_DIR.glob("*.json")) if config.LOG_DIR.exists() else []:
        r = read_json(p)
        if r and r.get("state") == "running":
            leader = proc_info(r.get("job_leader_pid", -1))
            alive = bool(leader and leader["start"] == r.get("job_leader_start"))
            launcher = proc_info(r.get("launcher_pid", -1))
            running.append(
                {
                    "run_id": r["run_id"],
                    "job": os.path.basename(r["job"]),
                    "job_sid": r.get("job_sid"),
                    "job_alive": alive,
                    "launcher_alive": bool(launcher and launcher["start"] == r.get("launcher_start")),
                }
            )
    print(f"  run records marked running: {json.dumps(running)}")
    stale = [r["run_id"] for r in running if not (r["job_alive"] or r["launcher_alive"])]
    if stale:
        print(f"  STALE: marked running but no process is alive (the run died without an end record): {stale}")
    return 0


# ------------------------------------------------------------------ stop (operator procedure, L2)
def stop_run(run_id, really):
    """The operator stop: signal only the processes proven to belong to run_id (same boot, recorded PIDs and start
    times), TERM then KILL, and add the stop to the run record. Without --yes it only shows what it would do."""

    def refuse(why):
        """Report why nothing was signalled and return the refusal exit code."""
        print(f"STOP REFUSED for run {run_id}: {why}. Nothing was signalled.")
        return config.EXIT_STOP_REFUSED

    rec_path = config.LOG_DIR / f"{run_id}.json"
    r = read_json(rec_path)
    if not r:
        return refuse(f"no readable run record {rec_path}")
    if r.get("state") != "running":
        return refuse(f"the record says state={r.get('state')!r}, not 'running'")
    need = ("boot_id", "job_sid", "job_leader_pid", "job_leader_start", "job")
    if any(r.get(k) is None for k in need):
        return refuse("the record is incomplete")
    if r["boot_id"] != boot_id():
        return refuse("the container has restarted since this run began (boot id differs)")
    sid, lpid, lstart = r["job_sid"], r["job_leader_pid"], r["job_leader_start"]
    others = [
        p.stem
        for p in config.LOG_DIR.glob("*.json")
        if p != rec_path
        and (read_json(p) or {}).get("state") == "running"
        and (read_json(p) or {}).get("job_sid") == sid
    ]
    if others:
        return refuse(f"ambiguous: other running records claim session {sid}: {others}")
    if sid in protected_sessions():
        return refuse(f"session {sid} is protected (init/tini, Jupyter or this shell)")
    leader = proc_info(lpid)
    if not leader:
        return refuse(f"the job leader pid {lpid} is not running (nothing to stop, or the record is stale)")
    if leader["start"] != lstart:
        return refuse(
            f"pid {lpid} now belongs to a different process (start time {leader['start']} != {lstart}): PID reuse"
        )
    if leader["sid"] != sid:
        return refuse(f"pid {lpid} is in session {leader['sid']}, not the recorded {sid}")
    cmd = proc_cmdline(lpid)
    if SPARK_SUBMIT_CLASS not in cmd or r["job"] not in cmd:
        return refuse(f"pid {lpid} is not spark-submit of the recorded job (cmdline: {cmd[:120]!r})")
    if lpid not in locked_holders():
        return refuse(f"the job leader {lpid} does not hold the writer lock, so it is not this run's writer")
    members = list(session_members(sid))
    bad = []
    for m in members:
        if m["start"] < lstart:
            bad.append((m["pid"], m["comm"], "started before the job leader"))
        elif m["comm"] in ("jupyter-lab", "jupyter", "tini") or m["pid"] in (1, os.getpid()):
            bad.append((m["pid"], m["comm"], "protected process"))
        elif m["pid"] != lpid and lpid not in ancestors(m["pid"]) and m["ppid"] != 1:
            bad.append((m["pid"], m["comm"], "not a descendant of the job leader"))
    if bad:
        return refuse(f"session {sid} contains processes that are not clearly this job's: {bad}")
    print(
        f"verified run {run_id}: job {os.path.basename(r['job'])}, session {sid}, leader pid {lpid} "
        f"(start {lstart}, holds the lock); members: {[(m['pid'], m['comm']) for m in members]}"
    )
    if not really:
        print("dry run: nothing signalled. Repeat with --yes to stop this session (TERM, then KILL).")
        return 0
    emptied = stop_session(sid, lstart, config.STOP_GRACE_SECONDS, log=print)
    # Never write back the copy read before signalling (that would overwrite the launcher's own final record).
    # Wait for the launcher process to finish its write, re-read, add the stop fields.
    lp, ls = r.get("launcher_pid"), r.get("launcher_start")
    deadline = time.time() + config.LEFTOVER_GRACE_SECONDS + STOP_RECORD_MARGIN_SECONDS
    while lp and time.time() < deadline:
        p = proc_info(lp)
        if not p or p["start"] != ls:
            break
        time.sleep(0.5)
    launcher_gone = not (lp and (p := proc_info(lp)) and p["start"] == ls)
    held = locked_holders()
    cur = read_json(rec_path) or r
    stop = {
        "stopped_by_operator": True,
        "stopped_utc": now_utc(),
        "stop_result": "session emptied" if emptied else "stop attempted (session did not empty)",
        "launcher_alive_at_stop_write": not launcher_gone,
    }
    if cur.get("state") == "finished":
        cur.update(stop)  # keep the launcher's state, exit_code, outcome
    else:  # launcher did not finish its record (e.g. it is gone)
        cur.update(stop, state="stopped by operator" if emptied else "stop attempted")
    write_json_atomic(rec_path, cur)
    print(f"session {sid} empty: {emptied}; lock {'still HELD by ' + str(held) if held else 'FREE'}")
    return 0 if emptied else config.EXIT_LAUNCHER_ERROR


# ------------------------------------------------------------------ notebook helper
def launch(job, *job_args, grace=None):
    """Run a write job from a notebook through the launcher. Returns the launcher's exit code (see the module
    docstring: e.g. 75 busy, 71 the job failed with a reserved code; the job's own code is in the run record).
    Interrupting the cell (KeyboardInterrupt) sends SIGTERM to the launcher, which stops the job cleanly (143).
    A kernel RESTART or SHUTDOWN does the same: Jupyter (jupyter_client 8.9.1) interrupts the kernel first, so
    the job is stopped cleanly too (task52_output.txt, S14b and S14c). The launcher runs in
    its OWN session, so if the kernel dies without that interrupt (crash, kill, out of memory) the job and the
    lock carry on; find it with --status and stop it with --stop.
    grace: after an interrupt, how long to wait for the launcher (default config.STOP_GRACE_SECONDS, plus a margin).
    It changes only this helper's wait, not the launcher's own grace."""
    p = subprocess.Popen(
        [sys.executable, LAUNCH_PY, str(job), *map(str, job_args)],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        start_new_session=True,
        text=True,
        bufsize=1,
        env={**os.environ, "KK_LAUNCH_ORIGIN": "jupyter"},
    )
    try:
        for line in p.stdout:
            print(line, end="", flush=True)
        return p.wait()
    except KeyboardInterrupt:
        print("[launch helper] interrupted: asking the launcher to stop the job (SIGTERM)", flush=True)
        p.send_signal(signal.SIGTERM)
        try:
            for line in p.stdout:
                print(line, end="", flush=True)
            return p.wait(timeout=(grace or config.STOP_GRACE_SECONDS) + HELPER_WAIT_MARGIN_SECONDS)
        except (KeyboardInterrupt, subprocess.TimeoutExpired):
            print("[launch helper] not waiting any longer; check with launch.py --status", flush=True)
            return None


def main(argv):
    """Command line: --status, --stop <run_id> [--yes], or <job.py> [args] to run a write job."""
    if not argv or argv[0] in ("-h", "--help"):
        print(__doc__)
        return config.EXIT_USAGE if not argv else 0
    try:
        # A fresh lake volume has neither the locks folder nor the lock file. Create what is missing; an existing
        # lock file is left exactly as it is (no truncation), so a lock held by a running writer is unaffected.
        config.LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
        os.close(os.open(config.LOCK_PATH, os.O_CREAT | os.O_RDWR, 0o644))
        if argv[0] == "--status" and len(argv) == 1:
            return status()
        if argv[0] == "--stop" and len(argv) in (2, 3) and (len(argv) == 2 or argv[2] == "--yes"):
            return stop_run(argv[1], really=len(argv) == 3)
        if argv[0].startswith("--"):
            print(__doc__)
            return config.EXIT_USAGE
        return run(argv[0], argv[1:], os.environ.get("KK_LAUNCH_ORIGIN", "terminal"))
    except Exception as e:  # the launcher itself broke
        say(f"launcher error: {type(e).__name__}: {e}")
        return config.EXIT_LAUNCHER_ERROR


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
