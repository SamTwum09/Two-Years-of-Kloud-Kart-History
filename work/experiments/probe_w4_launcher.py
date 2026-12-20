"""W4 probe (approved 2026-12-14): PROTOTYPE launcher for synthetic tests only. Not the production launcher.
Usage: python probe_w4_launcher.py --origin <terminal|jupyter> --run <id> -- <job mode> [job args...]
1. Starts its own session (dedicated process group).
2. Takes a non-blocking flock on the proposed lock path, or exits 75 (BUSY) showing the owner details.
3. Writes owner details (clue only) including a one-time token.
4. Starts spark-submit with the locked file descriptor inherited (pass_fds), so the JVM holds the same lock.
5. Forwards SIGTERM to its process group; exits with the child's code. Never deletes the lock file."""

import argparse
import datetime
import fcntl
import json
import os
import secrets
import signal
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))
from kk import config  # noqa: E402

LOCK = str(config.LOCK_PATH)
JOB = os.path.join(os.path.dirname(os.path.abspath(__file__)), "probe_w4_job.py")


def say(*a):
    print(f"[launcher pid={os.getpid()} pgid={os.getpgrp()} t={time.time():.3f}]", *a, flush=True)


parser = argparse.ArgumentParser(description="W4 probe launcher (prototype).")
parser.add_argument("--origin", required=True, choices=("terminal", "jupyter"))
parser.add_argument("--run", required=True, help="run id written into the owner details")
parser.add_argument("job", nargs="+", help="after --: job mode and its arguments")
args = parser.parse_args()
origin, run, job = args.origin, args.run, args.job
try:
    os.setsid()
except PermissionError:
    pass  # already a process-group leader
fd = os.open(LOCK, os.O_CREAT | os.O_RDWR, 0o644)
try:
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    with open(LOCK) as lock_file:
        owner = json.loads(lock_file.read() or "{}")
    owner.pop("token", None)
    say("BUSY; current owner details (clue only):", json.dumps(owner))
    sys.exit(75)
token = secrets.token_hex(16)
info = {
    "run_id": run,
    "job": job[0],
    "launcher_pid": os.getpid(),
    "pgid": os.getpgrp(),
    "origin": origin,
    "start_utc": datetime.datetime.now(datetime.UTC).isoformat(timespec="seconds"),
    "token": token,
}
os.ftruncate(fd, 0)
os.lseek(fd, 0, 0)
os.write(fd, (json.dumps(info) + "\n").encode())
os.fsync(fd)
say("LOCK ACQUIRED", json.dumps({k: v for k, v in info.items() if k != "token"}))
os.set_inheritable(fd, True)
child = subprocess.Popen(
    ["spark-submit", "--driver-memory", "768m", JOB, *job], pass_fds=(fd,), env=dict(os.environ, KK_W4_TOKEN=token)
)
say("SPAWNED spark-submit (becomes the driver JVM) pid", child.pid)


def on_term(signum, frame):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    say("SIGTERM received; forwarding SIGTERM to process group", os.getpgrp())
    os.killpg(os.getpgrp(), signal.SIGTERM)


signal.signal(signal.SIGTERM, on_term)
rc = child.wait()
say("CHILD EXITED rc", rc)
sys.exit(rc if rc >= 0 else 128 - rc)
