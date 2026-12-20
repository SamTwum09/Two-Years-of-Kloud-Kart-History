"""Snapshot-ID pinning verification probe (approved 2026-12-14). Verification only, not pipeline code.
Synthetic tables in lake.probe only. Every SQL statement is echoed.
Standalone with argv[1] = JSON {table: snapshot_id}: acts as an independent NEW report session pinned to those ids."""

import datetime
import json
import os
import subprocess
import sys

from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F

NS, TA, TB, PTR = "lake.probe", "lake.probe.t_a", "lake.probe.t_b", "lake.probe.published_runs"
VIEWS = {"v_a": TA, "v_b": TB}


def sql(spark, s, show=True):
    if show:
        print("    SQL> " + " ".join(s.split()), flush=True)
    return spark.sql(s).collect()


def err(e):
    return f"{type(e).__name__}: {str(e).splitlines()[0][:230]}"


def open_session(spark, ids, by="id"):
    """Pin one temp view per table. by='id' -> VERSION AS OF <snapshot id>; by='tag' -> VERSION AS OF '<tag>' (ids holds tags)."""
    for v, t in VIEWS.items():
        ref = ids[t] if by == "id" else f"'{ids[t]}'"
        sql(spark, f"CREATE OR REPLACE TEMP VIEW {v} AS SELECT * FROM {t} VERSION AS OF {ref}")


def report(spark, a="v_a", b="v_b"):
    r = spark.sql(f"""SELECT concat_ws(',', array_sort(collect_set(x.run))) a_runs, concat_ws(',', array_sort(collect_set(y.run))) b_runs,
                      CAST(sum(y.amount) AS STRING) b_total, (SELECT CAST(sum(amount) AS STRING) FROM {a}) a_total
                      FROM {a} x JOIN {b} y ON x.k = y.k""").collect()[0]
    return r.asDict()


def try_report(spark, a="v_a", b="v_b"):
    try:
        return {"ok": True, "report": report(spark, a, b)}
    except Exception as e:
        return {"ok": False, "error": err(e)}


if __name__ == "__main__" and len(sys.argv) > 1:  # ---------- independent new report session ----------
    spark = SparkSession.builder.appName("kk-probe-sid-reader").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    ids = json.loads(sys.argv[1])
    out = {}
    for t, sid in ids.items():
        spark.sql(f"REFRESH TABLE {t}")
        snaps = {r[0] for r in spark.sql(f"SELECT snapshot_id FROM {t}.snapshots").collect()}
        tags = {r[0] for r in spark.sql(f"SELECT snapshot_id FROM {t}.refs WHERE type = 'TAG'").collect()}
        out[t.split(".")[-1]] = {"snapshot_in_metadata": sid in snaps, "protected_by_a_tag": sid in tags}
    try:
        open_session(spark, ids)
        res = try_report(spark)
    except Exception as e:
        res = {"ok": False, "error": "view creation failed: " + err(e)}
    print("READER_RESULT " + json.dumps({"checks": out, **res}), flush=True)
    spark.stop()
    sys.exit(0)

# ======================================================================================= main probe
spark = SparkSession.builder.appName("kk-probe-snapshot-pinning").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
results = []


def log(test, status, observed, proves=""):
    results.append((test, status))
    print(
        f"\n[{status}] {test}\n    observed: {observed}" + (f"\n    proves:   {proves}" if proves else ""), flush=True
    )


def section(t):
    print("\n" + "=" * 100 + "\n" + t, flush=True)


def refs(t):
    spark.sql(f"REFRESH TABLE {t}")
    return {
        r["name"]: (r["type"], r["snapshot_id"])
        for r in spark.sql(f"SELECT name, type, snapshot_id FROM {t}.refs").collect()
    }


def snaps(t):
    spark.sql(f"REFRESH TABLE {t}")
    return {r[0] for r in spark.sql(f"SELECT snapshot_id FROM {t}.snapshots").collect()}


def new_reader(ids):
    p = subprocess.run(
        ["spark-submit", os.path.abspath(__file__), json.dumps(ids)], capture_output=True, text=True, timeout=300
    )
    line = [l for l in p.stdout.splitlines() if l.startswith("READER_RESULT ")]
    return (
        json.loads(line[0][14:])
        if line
        else {"ok": None, "error": f"no result, exit {p.returncode}: {p.stderr[-300:]}"}
    )


def publish(run, total):
    """Branch write -> validate -> tag -> ONE pointer commit (ids recorded) -> move main -> drop branch. Returns {table: snapshot_id}."""
    for t in (TA, TB):
        sql(spark, f"ALTER TABLE {t} CREATE BRANCH b_{run}")
    spark.createDataFrame([Row(k=i, run=run, amount=total / 2) for i in (1, 2)]).selectExpr(
        "CAST(k AS INT) k", "run", "CAST(amount AS DECIMAL(12,2)) amount"
    ).writeTo(f"{TA}.branch_b_{run}").overwrite(F.lit(True))
    spark.createDataFrame([Row(k=i, run=run, amount=total / 2) for i in (1, 2)]).selectExpr(
        "CAST(k AS INT) k", "run", "CAST(amount AS DECIMAL(12,2)) amount"
    ).writeTo(f"{TB}.branch_b_{run}").overwrite(F.lit(True))
    print(f"    DataFrame> writeTo('<table>.branch_b_{run}').overwrite(lit(True)) for t_a and t_b", flush=True)
    va = spark.sql(f"SELECT sum(amount) s FROM {TA} VERSION AS OF 'b_{run}'").collect()[0].s
    vb = spark.sql(f"SELECT sum(amount) s FROM {TB} VERSION AS OF 'b_{run}'").collect()[0].s
    assert va == vb, "validation failed"
    ids = {}
    for t in (TA, TB):
        ids[t] = refs(t)[f"b_{run}"][1]
        sql(spark, f"ALTER TABLE {t} CREATE TAG run_{run} AS OF VERSION {ids[t]}")
    seq = spark.sql(f"SELECT coalesce(max(seq), 0) m FROM {PTR}").collect()[0].m + 1
    sql(
        spark,
        f"INSERT INTO {PTR} SELECT {seq}, '{run}', map('{TA}', named_struct('tag', 'run_{run}', 'snapshot_id', CAST({ids[TA]} AS BIGINT)), "
        f"'{TB}', named_struct('tag', 'run_{run}', 'snapshot_id', CAST({ids[TB]} AS BIGINT)))",
    )
    for t in (TA, TB):
        sql(spark, f"CALL lake.system.fast_forward('{t[5:]}', 'main', 'b_{run}')")
        sql(spark, f"ALTER TABLE {t} DROP BRANCH b_{run}")
    return ids


def pointer_ids(seq=None):
    spark.sql(f"REFRESH TABLE {PTR}")
    where = f"WHERE seq = {seq}" if seq else "ORDER BY seq DESC LIMIT 1"
    r = spark.sql(f"SELECT run_id, refs FROM {PTR} {where}").collect()[0]
    return r.run_id, {t: v["snapshot_id"] for t, v in r.refs.items()}


existing = [r[0] for r in spark.sql("SHOW NAMESPACES IN lake").collect()]
print("app id:", spark.sparkContext.applicationId, "| namespaces in lake before:", existing, flush=True)
if existing:
    print("ABORT: lake already has namespaces - nothing created")
    sys.exit(2)

created = False
try:
    sql(spark, f"CREATE NAMESPACE {NS}")
    created = True
    sql(spark, f"CREATE TABLE {TA} (k INT, run STRING, amount DECIMAL(12,2)) USING iceberg")
    sql(spark, f"CREATE TABLE {TB} (k INT, run STRING, amount DECIMAL(12,2)) USING iceberg")
    sql(
        spark,
        f"CREATE TABLE {PTR} (seq BIGINT, run_id STRING, refs MAP<STRING, STRUCT<tag: STRING, snapshot_id: BIGINT>>) USING iceberg",
    )
    sql(spark, f"INSERT INTO {TA} VALUES (0, 'seed', 0.00)")
    sql(spark, f"INSERT INTO {TB} VALUES (0, 'seed', 0.00)")

    # ----- TEST 1 -----
    section("TEST 1 publish validated run r1 with tags and recorded snapshot ids")
    ids_r1 = publish("r1", 100)
    run, rec = pointer_ids()
    tags_ok = all(refs(t)["run_r1"] == ("TAG", ids_r1[t]) for t in (TA, TB))
    ptr_commits = spark.sql(f"SELECT count(*) c FROM {PTR}.snapshots").collect()[0].c
    log(
        "1 publish r1: tags and pointer ids agree",
        "PASS" if run == "r1" and rec == ids_r1 and tags_ok and ptr_commits == 1 else "FAIL",
        f"pointer run {run}, recorded ids {rec}; tags point at the same ids {tags_ok}; pointer commits {ptr_commits}",
    )

    # ----- TEST 2 + 3 -----
    section("TEST 2/3 session views pinned by snapshot id from the pointer; both tables at r1")
    S1 = spark.newSession()
    _, ids = pointer_ids()
    open_session(S1, ids, by="id")
    S1.sql(
        f"CREATE OR REPLACE TEMP VIEW v_a_tag AS SELECT * FROM {TA} VERSION AS OF 'run_r1'"
    )  # comparison: tag-pinned view
    S1.sql(f"CREATE OR REPLACE TEMP VIEW v_b_tag AS SELECT * FROM {TB} VERSION AS OF 'run_r1'")
    print(
        "    SQL> CREATE OR REPLACE TEMP VIEW v_a_tag AS SELECT * FROM lake.probe.t_a VERSION AS OF 'run_r1'   (and v_b_tag; comparison only)"
    )
    r = try_report(S1)
    log(
        "2/3 id-pinned views return r1 for both tables",
        "PASS"
        if r["ok"]
        and r["report"]["a_runs"] == r["report"]["b_runs"] == "r1"
        and r["report"]["a_total"] == r["report"]["b_total"] == "100.00"
        else "FAIL",
        f"{r}",
    )

    # ----- TEST 8 (before tag deletion, so it isolates 'another run published') -----
    section("TEST 8 open session keeps reading r1 after r2 is published")
    ids_r2 = publish("r2", 200)
    r = try_report(S1)
    now_run, _ = pointer_ids()
    log(
        "8 id-pinned session unaffected by publishing r2",
        "PASS" if r["ok"] and r["report"]["a_runs"] == "r1" and now_run == "r2" else "FAIL",
        f"pointer now {now_run}; open session report {r}; main now {spark.sql(f'SELECT collect_set(run) FROM {TA}').collect()[0][0]}",
    )

    # ----- TEST 4 -----
    section("TEST 4 delete the r1 tags while the session is open")
    for t in (TA, TB):
        sql(spark, f"ALTER TABLE {t} DROP TAG run_r1")
    r_id, r_tag = try_report(S1), try_report(S1, "v_a_tag", "v_b_tag")
    in_meta = {t[11:]: ids_r1[t] in snaps(t) for t in (TA, TB)}
    log(
        "4 tags deleted: id-pinned views keep working; tag-pinned views",
        "PASS" if r_id["ok"] and r_id["report"]["a_runs"] == "r1" else "FAIL",
        f"id-pinned report {r_id}; tag-pinned report {r_tag}; r1 snapshots still in metadata {in_meta}",
        "id-pinned views do not depend on the tag; tag-pinned views are re-resolved at query time"
        if not r_tag["ok"]
        else "",
    )

    # ----- TEST 5 -----
    section("TEST 5 new session (separate process) pinned to r1 ids after tag deletion")
    rd5 = new_reader({t: ids_r1[t] for t in (TA, TB)})
    log(
        "5 new session with r1 ids works while snapshots exist, but they are no longer protected",
        "PASS" if rd5.get("ok") and rd5["report"]["a_runs"] == "r1" else "FAIL",
        f"{rd5}",
        "recorded + still in metadata = queryable; but no tag protects it",
    )

    # ----- TEST 6 -----
    section("TEST 6 snapshot expiry: untagged r1 vs tagged r2")
    before = {t[11:]: snaps(t) for t in (TA, TB)}
    cutoff = (datetime.datetime.now(datetime.UTC) + datetime.timedelta(seconds=5)).strftime("%Y-%m-%d %H:%M:%S")
    for t in (TA, TB):
        out = sql(
            spark,
            f"CALL lake.system.expire_snapshots(table => '{t[5:]}', older_than => TIMESTAMP '{cutoff}', retain_last => 1)",
        )
        print("    expire output:", [tuple(x) for x in out])
    after = {t[11:]: snaps(t) for t in (TA, TB)}
    r1_kept = {t[11:]: ids_r1[t] in after[t[11:]] for t in (TA, TB)}
    r2_kept = {t[11:]: ids_r2[t] in after[t[11:]] for t in (TA, TB)}
    r_open = try_report(S1)
    still_recorded = pointer_ids(1)[1] == ids_r1
    log(
        "6 expiry removes the recorded-but-untagged r1 snapshots; tagged r2 survives",
        "PASS" if not any(r1_kept.values()) and all(r2_kept.values()) else "FAIL",
        f"snapshot counts before {{{', '.join(f'{k}: {len(v)}' for k, v in before.items())}}} after {{{', '.join(f'{k}: {len(v)}' for k, v in after.items())}}}; "
        f"r1 kept {r1_kept}; r2 kept {r2_kept}; r1 ids still recorded in pointer {still_recorded}; OPEN session pinned to r1 now: {r_open}",
        "recording an id in the pointer does NOT protect it; only a tag (or branch) does",
    )

    # ----- TEST 7 -----
    section("TEST 7 invalid, missing or expired snapshot ids")
    cases = {}
    for label, sid in (("expired r1 id", ids_r1[TA]), ("never existed id", 1234567890123456789), ("negative id", -1)):
        try:
            spark.sql(f"SELECT count(*) FROM {TA} VERSION AS OF {sid}").collect()
            cases[label] = "query succeeded (unexpected)"
        except Exception as e:
            cases[label] = "refused: " + err(e)
    try:
        spark.sql(f"CREATE OR REPLACE TEMP VIEW v_bad AS SELECT * FROM {TA} VERSION AS OF 1234567890123456789")
        cases["create view on bad id"] = "view created (resolution deferred?)"
        try:
            spark.sql("SELECT count(*) FROM v_bad").collect()
            cases["query view on bad id"] = "succeeded (unexpected)"
        except Exception as e:
            cases["query view on bad id"] = "refused: " + err(e)
    except Exception as e:
        cases["create view on bad id"] = "refused at creation: " + err(e)
    rd7 = new_reader({t: ids_r1[t] for t in (TA, TB)})
    allref = all(v.startswith("refused") for k, v in cases.items() if k != "create view on bad id")
    log(
        "7 bad ids are refused, never answered from main",
        "PASS" if allref and rd7.get("ok") is False else "FAIL",
        f"{cases}; new session with expired r1 ids: {rd7}",
    )
finally:
    if created:
        for t in (TA, TB, PTR):
            spark.sql(f"DROP TABLE IF EXISTS {t} PURGE")
        spark.sql(f"DROP NAMESPACE IF EXISTS {NS}")
    print(
        "\ncleanup: namespaces in lake now:",
        [r[0] for r in spark.sql("SHOW NAMESPACES IN lake").collect()],
        "| warehouse/probe exists:",
        os.path.exists("/home/jovyan/lake/warehouse/probe"),
        "| warehouse/kk exists:",
        os.path.exists("/home/jovyan/lake/warehouse/kk"),
    )
    print("SUMMARY:", results)
    spark.stop()
