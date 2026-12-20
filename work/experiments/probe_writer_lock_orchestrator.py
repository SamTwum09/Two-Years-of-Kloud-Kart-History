"""Single-writer probe orchestrator (approved 2026-12-14). Runs with plain `python` inside the spark container.
Starts synthetic worker processes, kills them on purpose, and prints what each observed. Phase arg: B | C | teardown."""

import fcntl
import os
import signal
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
WORKER = os.path.join(HERE, "probe_writer_lock_worker.py")
LOGDIR = "/tmp/kk_probe_logs"
LOCKFILE = "/tmp/kk_probe_writer.lock"
os.makedirs(LOGDIR, exist_ok=True)
SPARK = ["spark-submit", "--driver-memory", "768m", WORKER]
n = 0


def start(args, spark=True):
    global n
    n += 1
    log = os.path.join(LOGDIR, f"{n:02d}_{args[0]}.log")
    cmd = (SPARK if spark else ["python", WORKER]) + args
    print(f"  $ {' '.join(cmd)}   (log {os.path.basename(log)})", flush=True)
    p = subprocess.Popen(cmd, stdout=open(log, "w"), stderr=subprocess.STDOUT, start_new_session=True)
    p.log = log
    return p


def lines(p, key=None):
    out = [l.rstrip() for l in open(p.log) if l.startswith("[")]
    return [l for l in out if key is None or key in l]


def wait_for(p, key, timeout=240):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if lines(p, key):
            return True
        if p.poll() is not None and not lines(p, key):
            return False
        time.sleep(0.3)
    return False


def run(args, spark=True, timeout=300):
    p = start(args, spark)
    p.wait(timeout=timeout)
    return p


def show(
    p,
    keys=(
        "RESULT",
        "LOCK",
        "PAUSED",
        "PUBLISHED",
        "INTEGRITY",
        "POINTER",
        "STATE",
        "COMMIT FAILED",
        "ABORT",
        "still working",
    ),
):
    for l in lines(p):
        if any(k in l for k in keys):
            print("    " + l[:600], flush=True)


def lock_free():
    fd = os.open(LOCKFILE, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(fd, fcntl.LOCK_UN)
        return True
    except BlockingIOError:
        return False
    finally:
        os.close(fd)


def alive_in_group(pgid):
    out = subprocess.run(["ps", "-eo", "pid,pgid,comm", "--no-headers"], capture_output=True, text=True).stdout
    return [l.split() for l in out.splitlines() if l.split()[1] == str(pgid)]


def head(t):
    print("\n" + "=" * 100 + f"\n{t}", flush=True)


phase = sys.argv[1]

if phase == "B":
    head("SETUP synthetic objects in lake.probe")
    show(run(["setup"]), ("SETUP", "ABORT"))

    head("B1 Hadoop catalog: two PROCESSES appending to the same table at the same time (15 commits each)")
    a, b = start(["append_loop", "A", "15"]), start(["append_loop", "B", "15"])
    a.wait()
    b.wait()
    show(a)
    show(b)
    show(run(["state"]), ("STATE",))

    head("B2 control-table lock, read-then-insert: two processes at nearly the same time")
    a, b = start(["lockrow_naive", "owner-A"]), start(["lockrow_naive", "owner-B"])
    a.wait()
    b.wait()
    show(a)
    show(b)
    show(run(["state"]), ("STATE",))

    head("B3 control-table lock, conditional MERGE (insert only if no row): two processes at nearly the same time")
    run(["reset_lock"])
    a, b = start(["lockrow_merge", "owner-A"]), start(["lockrow_merge", "owner-B"])
    a.wait()
    b.wait()
    show(a)
    show(b)
    show(run(["state"]), ("STATE",))

if phase == "C":
    head("C1 second writer cannot acquire while the first owns the lock")
    a = start(["hold", "15"], spark=False)
    wait_for(a, "LOCK ACQUIRED")
    b = run(["hold", "1"], spark=False)
    a.wait()
    show(a)
    show(b)

    head("C2a crash of the owner (SIGKILL whole process) releases the lock")
    a = start(["hold", "120"], spark=False)
    wait_for(a, "LOCK ACQUIRED")
    print(f"  $ kill -9 -{a.pid}   (owner process group)")
    os.killpg(a.pid, signal.SIGKILL)
    a.wait()
    b = run(["hold", "1"], spark=False)
    show(a)
    show(b)

    head("C2b Spark owner: SIGKILL only the driver JVM while the Python driver holds the lock and keeps calling Spark")
    a = start(["spark_hold"])
    wait_for(a, "LOCK ACQUIRED")
    time.sleep(5)
    jvm = [p for p in alive_in_group(a.pid) if p[2] == "java"]
    print("  group before:", alive_in_group(a.pid))
    print(f"  $ kill -9 {jvm[0][0]}   (JVM only)")
    os.kill(int(jvm[0][0]), signal.SIGKILL)
    t0 = time.time()
    freed = None
    while time.time() - t0 < 60:
        if lock_free():
            freed = round(time.time() - t0, 1)
            break
        time.sleep(0.5)
    print(f"  lock free after JVM kill: {freed is not None} (after {freed}s); group now: {alive_in_group(a.pid)}")
    try:
        os.killpg(a.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    a.wait()
    show(a)

    head("C3 hung owner (SIGSTOP): lock is NOT reclaimable while the owner is alive; resumes and releases normally")
    a = start(["hold", "12"], spark=False)
    wait_for(a, "LOCK ACQUIRED")
    print(f"  $ kill -STOP {a.pid}")
    os.kill(a.pid, signal.SIGSTOP)
    b = run(["hold", "1"], spark=False)
    print(f"  $ kill -CONT {a.pid}")
    os.kill(a.pid, signal.SIGCONT)
    a.wait()
    c = run(["hold", "1"], spark=False)
    show(a)
    show(b)
    show(c)

    head("C4 near-simultaneous acquisition: 10 rounds x 8 processes started together")
    for rnd in range(10):
        ps = [start(["hold", "2"], spark=False) for _ in range(8)]
        for p in ps:
            p.wait()
        got = sum(1 for p in ps if lines(p, "LOCK ACQUIRED"))
        busy = sum(1 for p in ps if lines(p, "LOCK BUSY"))
        print(f"  round {rnd + 1}: acquired={got} busy={busy}")

    head("C5 release after a successful run")
    a = run(["hold", "1"], spark=False)
    print("  lock free after owner exited:", lock_free())
    show(a)

    head("C6 publication under the lock: normal run, crash after tags, crash after pointer, recovery")
    show(run(["publish", "r1", "none"]))
    a = start(["publish", "r2", "after_tags"])
    wait_for(a, "PAUSED")
    print("  second publisher while r2 holds the lock:")
    show(run(["publish", "rX", "none"]))
    print(f"  $ kill -9 -{a.pid}   (crash after tags, before pointer)")
    os.killpg(a.pid, signal.SIGKILL)
    a.wait()
    show(run(["state"]), ("STATE",))
    show(run(["recover"]))
    show(run(["state"]), ("STATE",))
    a = start(["publish", "r3", "after_pointer"])
    wait_for(a, "PAUSED")
    print(f"  $ kill -9 -{a.pid}   (crash after pointer, before main moved)")
    os.killpg(a.pid, signal.SIGKILL)
    a.wait()
    show(run(["state"]), ("STATE",))
    show(run(["recover"]))
    show(run(["state"]), ("STATE",))

    head("C7 maintenance (compaction) honouring the lock while a run owns it")
    a = start(["publish", "r4", "hold_after"])
    wait_for(a, "PAUSED")
    show(run(["maintenance"]))
    print(f"  $ kill -9 -{a.pid}   (end the holder; publication already complete)")
    os.killpg(a.pid, signal.SIGKILL)
    a.wait()
    show(run(["maintenance"]))
    show(run(["state"]), ("STATE",))

if phase == "teardown":
    show(run(["teardown"]), ("namespaces",))
