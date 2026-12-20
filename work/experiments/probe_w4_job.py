"""W4 probe (approved 2026-12-14): synthetic job run by spark-submit. Objects in lake.probe only.
Modes: setup | write <seconds> | snapshots <since_epoch> (read-only, no self-check) | teardown
Write modes run a SELF-CHECK before creating a SparkSession:
  (1) KK_W4_TOKEN present, (2) equals the token in the lock file, (3) the lock is currently held,
  (4) an ANCESTOR process of this one has the lock file open (the inherited, locked descriptor)."""

import fcntl
import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))
from kk import config  # noqa: E402

LOCK, NS, T = str(config.LOCK_PATH), "lake.probe", "lake.probe.w4_writes"
mode, a = sys.argv[1], sys.argv[2:]


def say(*x):
    print(f"[job pid={os.getpid()} ppid={os.getppid()} pgid={os.getpgrp()} t={time.time():.3f}]", *x, flush=True)


def stat(p):
    s = open(f"/proc/{p}/stat").read()
    rest = s[s.rindex(")") + 2 :].split()
    return int(rest[1]), s[s.index("(") + 1 : s.rindex(")")]  # ppid, comm


def ancestors(p):
    out = []
    while p > 1:
        p = stat(p)[0]
        out.append(p)
    return out


def fd_holders():
    hs = []
    for d in os.listdir("/proc"):
        if d.isdigit():
            try:
                for f in os.listdir(f"/proc/{d}/fd"):
                    if os.readlink(f"/proc/{d}/fd/{f}") == LOCK:
                        hs.append(int(d))
                        break
            except OSError:
                pass
    return hs


def fail(why):
    say("SELF-CHECK FAIL:", why, "- refusing to run; no SparkSession created")
    sys.exit(3)


if mode != "snapshots":
    tok = os.environ.get("KK_W4_TOKEN")
    if not tok:
        fail("no launcher token in environment")
    if json.loads(open(LOCK).read() or "{}").get("token") != tok:
        fail("token does not match the lock file")
    fd = os.open(LOCK, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)
        fail("lock is not held by anyone")
    except BlockingIOError:
        os.close(fd)
    anc, hold = ancestors(os.getpid()), fd_holders()
    mine = [p for p in anc if p in hold]
    if not mine:
        fail(f"no ancestor holds the lock (ancestors {anc}, holders {hold})")
    say("SELF-CHECK PASS: token matches; lock held; ancestor holder(s)", [(p, stat(p)[1]) for p in mine])

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName(f"kk-probe-w4-{mode}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


def sql(s):
    say("SQL>", " ".join(s.split()))
    return spark.sql(s).collect()


if mode == "setup":
    ns = [r[0] for r in spark.sql("SHOW NAMESPACES IN lake").collect()]
    if ns:
        say("ABORT: lake already has namespaces", ns)
        spark.stop()
        sys.exit(2)
    sql(f"CREATE NAMESPACE {NS}")
    sql(f"CREATE TABLE {T} (i INT, ts TIMESTAMP) USING iceberg")
    say("SETUP DONE")
elif mode == "write":
    dur, i, t0 = float(a[0]), 0, time.time()
    while time.time() - t0 < dur:
        spark.sql(f"INSERT INTO {T} VALUES ({i}, current_timestamp())").collect()
        say("WRITE committed", i)
        i += 1
        time.sleep(0.5)
    say("WRITE LOOP DONE commits", i)
elif mode == "snapshots":
    since = float(a[0])
    rows = spark.sql(f"SELECT unix_millis(committed_at) ms, summary['spark.app.id'] app FROM {T}.snapshots").collect()
    after = [(r.ms, r.app) for r in rows if r.ms / 1000 > since]
    say("SNAPSHOTS total", len(rows), "committed after", since, ":", len(after), after)
elif mode == "teardown":
    sql(f"DROP TABLE IF EXISTS {T} PURGE")
    sql(f"DROP NAMESPACE IF EXISTS {NS}")
    say("namespaces now", [r[0] for r in spark.sql("SHOW NAMESPACES IN lake").collect()])
spark.stop()
