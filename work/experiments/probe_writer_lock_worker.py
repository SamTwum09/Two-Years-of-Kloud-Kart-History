"""Single-writer probe worker (approved 2026-12-14). Verification only; synthetic objects in lake.probe only.
Modes without Spark (plain python):  hold <seconds>
Modes with Spark (spark-submit):     setup | append_loop <tag> <n> | lockrow_naive <owner> | lockrow_merge <owner> |
                                     publish <run> <pause_at> | recover | maintenance | spark_hold | state | teardown
Every SQL statement is echoed. The OS lock is fcntl.flock on LOCKFILE (container-local, advisory)."""

import fcntl
import json
import os
import sys
import time

LOCKFILE = "/tmp/kk_probe_writer.lock"
NS, TA, TB, PTR, LOCKT, RACE = (
    "lake.probe",
    "lake.probe.t_a",
    "lake.probe.t_b",
    "lake.probe.published_runs",
    "lake.probe.writer_lock",
    "lake.probe.race",
)
mode, args = sys.argv[1], sys.argv[2:]
PID = os.getpid()


def say(*a):
    print(f"[{mode} pid={PID} t={time.time():.3f}]", *a, flush=True)


def try_lock():
    fd = os.open(LOCKFILE, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    os.ftruncate(fd, 0)
    os.write(fd, f"{PID}\n".encode())
    return fd


# ---------------- no-Spark mode ----------------
if mode == "hold":
    fd = try_lock()
    if fd is None:
        say("LOCK BUSY")
        sys.exit(10)
    say("LOCK ACQUIRED")
    time.sleep(float(args[0]))
    say("LOCK RELEASING")
    fcntl.flock(fd, fcntl.LOCK_UN)
    os.close(fd)
    sys.exit(0)

# ---------------- Spark modes ----------------
from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName(f"kk-probe-lock-{mode}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


def sql(s):
    say("SQL> " + " ".join(s.split()))
    return spark.sql(s).collect()


def refs(t):
    spark.sql(f"REFRESH TABLE {t}")
    return {
        r["name"]: (r["type"], r["snapshot_id"])
        for r in spark.sql(f"SELECT name, type, snapshot_id FROM {t}.refs").collect()
    }


def err(e):
    return f"{type(e).__name__}: {str(e).splitlines()[0][:220]}"


def finish(code=0):
    spark.stop()
    sys.exit(code)


if mode == "setup":
    ns = [r[0] for r in spark.sql("SHOW NAMESPACES IN lake").collect()]
    if ns:
        say("ABORT: lake already has namespaces", ns)
        finish(2)
    sql(f"CREATE NAMESPACE {NS}")
    for t in (TA, TB):
        sql(f"CREATE TABLE {t} (k INT, run STRING, amount DECIMAL(12,2)) USING iceberg")
        sql(f"INSERT INTO {t} VALUES (0, 'seed', 0.00)")
    sql(f"CREATE TABLE {PTR} (seq BIGINT, run_id STRING, refs MAP<STRING, BIGINT>) USING iceberg")
    sql(f"CREATE TABLE {LOCKT} (lock_name STRING, owner STRING) USING iceberg")
    sql(f"CREATE TABLE {RACE} (writer STRING, i INT) USING iceberg")
    say("SETUP DONE")
    finish()

if mode == "append_loop":  # Hadoop-catalog commit race: N appends from this process
    tag, n = args[0], int(args[1])
    fails = 0
    for i in range(n):
        try:
            spark.sql(f"INSERT INTO {RACE} VALUES ('{tag}', {i})").collect()
        except Exception as e:
            fails += 1
            say("COMMIT FAILED", err(e))
    say(f"RESULT appended_ok={n - fails} failed={fails}")
    finish()

if mode == "lockrow_naive":  # read-then-insert lock row (no atomic guarantee expected)
    owner = args[0]
    spark.sql(f"REFRESH TABLE {LOCKT}")
    held = spark.sql(f"SELECT owner FROM {LOCKT} WHERE lock_name = 'writer'").collect()
    say("SQL> SELECT owner FROM lake.probe.writer_lock WHERE lock_name = 'writer'  ->", [r[0] for r in held])
    if held:
        say("RESULT BUSY")
        finish()
    time.sleep(3)  # realistic gap between check and write
    sql(f"INSERT INTO {LOCKT} VALUES ('writer', '{owner}')")
    say("RESULT ACQUIRED (believes it owns the lock)")
    finish()

if mode == "lockrow_merge":  # conditional insert via MERGE: does Iceberg validation make it atomic?
    owner = args[0]
    try:
        sql(
            f"MERGE INTO {LOCKT} t USING (SELECT 'writer' AS lock_name, '{owner}' AS owner) s ON t.lock_name = s.lock_name "
            f"WHEN NOT MATCHED THEN INSERT *"
        )
        spark.sql(f"REFRESH TABLE {LOCKT}")
        rows = [r[0] for r in spark.sql(f"SELECT owner FROM {LOCKT} WHERE lock_name = 'writer'").collect()]
        say("RESULT MERGE COMMITTED; owners now", rows, "-> acquired" if owner in rows else "-> not acquired")
    except Exception as e:
        say("RESULT MERGE FAILED", err(e))
    finish()

if mode == "publish":  # version-aware publication under the OS lock, with an optional pause to be killed in
    run, pause_at = args[0], args[1]
    fd = try_lock()
    if fd is None:
        say("LOCK BUSY - not publishing")
        finish(10)
    say("LOCK ACQUIRED")
    for t in (TA, TB):
        sql(f"ALTER TABLE {t} CREATE BRANCH b_{run}")
        spark.createDataFrame([Row(k=i, run=run, amount=50.0) for i in (1, 2)]).selectExpr(
            "CAST(k AS INT) k", "run", "CAST(amount AS DECIMAL(12,2)) amount"
        ).writeTo(f"{t}.branch_b_{run}").overwrite(F.lit(True))
        say(f"DataFrame> writeTo('{t}.branch_b_{run}').overwrite(lit(True))")
    ids = {}
    for t in (TA, TB):
        ids[t] = refs(t)[f"b_{run}"][1]
        sql(f"ALTER TABLE {t} CREATE TAG run_{run} AS OF VERSION {ids[t]}")
    if pause_at == "after_tags":
        say("PAUSED after_tags")
        time.sleep(300)
    seq = spark.sql(f"SELECT coalesce(max(seq), 0) m FROM {PTR}").collect()[0].m + 1
    sql(
        f"INSERT INTO {PTR} SELECT {seq}, '{run}', map('{TA}', CAST({ids[TA]} AS BIGINT), '{TB}', CAST({ids[TB]} AS BIGINT))"
    )
    if pause_at == "after_pointer":
        say("PAUSED after_pointer")
        time.sleep(300)
    for t in (TA, TB):
        sql(f"CALL lake.system.fast_forward('{t[5:]}', 'main', 'b_{run}')")
        sql(f"ALTER TABLE {t} DROP BRANCH b_{run}")
    if pause_at == "hold_after":
        say("PAUSED hold_after (publication done, lock still held)")
        time.sleep(300)
    fcntl.flock(fd, fcntl.LOCK_UN)
    os.close(fd)
    say("PUBLISHED and LOCK RELEASED")
    finish()

if mode == "recover":  # takes the lock, inspects pointer/tags/branches, completes or abandons
    fd = try_lock()
    if fd is None:
        say("LOCK BUSY - cannot recover")
        finish(10)
    say("LOCK ACQUIRED")
    spark.sql(f"REFRESH TABLE {PTR}")
    prow = spark.sql(f"SELECT seq, run_id, refs FROM {PTR} ORDER BY seq DESC LIMIT 1").collect()
    nrows = spark.sql(f"SELECT count(*) c, count(DISTINCT seq) d FROM {PTR}").collect()[0]
    cur = prow[0] if prow else None
    published = {r[0] for r in spark.sql(f"SELECT run_id FROM {PTR}").collect()}  # tags of ANY published run are kept
    say(
        "POINTER rows",
        nrows.c,
        "distinct seq",
        nrows.d,
        "latest",
        (cur.seq, cur.run_id, dict(cur.refs)) if cur else None,
    )
    actions = []
    for t in (TA, TB):
        r = refs(t)
        if cur:  # integrity: pointer snapshot exists and its tag agrees
            sid = cur.refs[t]
            tag = r.get(f"run_{cur.run_id}")
            snaps = {x[0] for x in spark.sql(f"SELECT snapshot_id FROM {t}.snapshots").collect()}
            say(f"INTEGRITY {t}: snapshot exists {sid in snaps}; tag matches {tag == ('TAG', sid)}")
            if r["main"][1] != sid:  # published but main not moved: complete
                br = f"b_{cur.run_id}"
                if br in r:
                    sql(f"CALL lake.system.fast_forward('{t[5:]}', 'main', '{br}')")
                    actions.append(f"{t}: completed main move")
        for name, (typ, _) in list(r.items()):  # abandon artefacts of runs the pointer never named
            run = name.split("_", 1)[1] if "_" in name else None
            if name != "main" and run and run not in published:
                sql(f"ALTER TABLE {t} DROP {'TAG' if typ == 'TAG' else 'BRANCH'} {name}")
                actions.append(f"{t}: dropped {typ.lower()} {name}")
            elif typ == "BRANCH" and run in published:
                sql(f"ALTER TABLE {t} DROP BRANCH {name}")
                actions.append(f"{t}: dropped finished branch {name}")
    final = {t[11:]: (refs(t)["main"][1] == cur.refs[t]) if cur else None for t in (TA, TB)}
    say("RESULT actions", actions, "| main == pointer snapshot:", final)
    fcntl.flock(fd, fcntl.LOCK_UN)
    os.close(fd)
    finish()

if mode == "maintenance":  # compaction that honours the lock
    before = refs(TA)["main"][1]
    fd = try_lock()
    if fd is None:
        say(f"LOCK BUSY - maintenance skipped; main snapshot unchanged {refs(TA)['main'][1] == before}")
        finish(10)
    say("LOCK ACQUIRED")
    out = sql("CALL lake.system.rewrite_data_files(table => 'probe.t_a', options => map('rewrite-all', 'true'))")
    say("RESULT rewrite output", [tuple(x) for x in out], "| main changed", refs(TA)["main"][1] != before)
    fcntl.flock(fd, fcntl.LOCK_UN)
    os.close(fd)
    finish()

if mode == "spark_hold":  # holds the lock while doing continuous Spark work (JVM-kill test)
    fd = try_lock()
    if fd is None:
        say("LOCK BUSY")
        finish(10)
    say("LOCK ACQUIRED, working")
    i = 0
    while True:
        spark.range(1000).selectExpr("sum(id)").collect()
        i += 1
        if i % 20 == 0:
            say("still working", i)
        time.sleep(0.2)

if mode == "reset_lock":
    sql(f"DELETE FROM {LOCKT}")
    finish()

if mode == "state":
    out = {"pointer": [(r.seq, r.run_id) for r in spark.sql(f"SELECT seq, run_id FROM {PTR} ORDER BY seq").collect()]}
    spark.sql(f"REFRESH TABLE {RACE}")
    spark.sql(f"REFRESH TABLE {LOCKT}")
    out["race_rows_by_writer"] = {
        r[0]: r[1] for r in spark.sql(f"SELECT writer, count(*) FROM {RACE} GROUP BY writer").collect()
    }
    out["race_snapshots"] = spark.sql(f"SELECT count(*) FROM {RACE}.snapshots").collect()[0][0]
    out["lock_rows"] = [tuple(r) for r in spark.sql(f"SELECT lock_name, owner FROM {LOCKT}").collect()]
    for t in (TA, TB):
        out[t[11:]] = {k: v[1] for k, v in refs(t).items()}
    say("STATE " + json.dumps(out))
    finish()

if mode == "teardown":
    for t in (TA, TB, PTR, LOCKT, RACE):
        sql(f"DROP TABLE IF EXISTS {t} PURGE")
    sql(f"DROP NAMESPACE IF EXISTS {NS}")
    say("namespaces now", [r[0] for r in spark.sql("SHOW NAMESPACES IN lake").collect()])
    finish()
