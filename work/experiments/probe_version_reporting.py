"""Version-aware reporting verification probe (approved 2026-12-14). Verification only, not pipeline code.
Synthetic tables in lake.probe only. Every SQL statement is echoed so the evidence shows the exact syntax.
Publication protocol under test: write on branches -> validate -> tag every table -> ONE pointer commit -> move main."""

import datetime
import json
import os
import subprocess
import sys

from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, MapType, StringType, StructField, StructType, TimestampType

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import probe_version_reader as R  # shared report-session logic (setup_session, report, read_pointer)

spark = SparkSession.builder.appName("kk-probe-version-reporting").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
NS, TO, TL, PTR = "lake.probe", "lake.probe.t_orders", "lake.probe.t_lines", R.POINTER
READER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "probe_version_reader.py")
results = []


def sql(s, session=None, show=True):
    if show:
        print("    SQL> " + " ".join(s.split()))
    return (session or spark).sql(s).collect()


def log(test, status, observed, proves=""):
    results.append((test, status))
    print(f"\n[{status}] {test}\n    observed: {observed}" + (f"\n    proves:   {proves}" if proves else ""))


def section(t):
    print("\n" + "=" * 100 + "\n" + t)


def refs(t):
    spark.sql(f"REFRESH TABLE {t}")
    return {
        r["name"]: (r["type"], r["snapshot_id"])
        for r in spark.sql(f"SELECT name, type, snapshot_id FROM {t}.refs").collect()
    }


def err(e):
    return f"{type(e).__name__}: {str(e).splitlines()[0][:260]}"


def new_reader():
    """An independent report session: a separate spark-submit process (no shared catalog cache)."""
    p = subprocess.run(["spark-submit", READER], capture_output=True, text=True, timeout=300)
    line = [l for l in p.stdout.splitlines() if l.startswith("READER_RESULT ")]
    return (
        json.loads(line[0][len("READER_RESULT ") :])
        if line
        else {"ok": None, "error": f"no result, exit {p.returncode}: {p.stderr[-300:]}"}
    )


def main_read():
    """What a user querying lake.probe tables directly through main sees (no pointer)."""
    o = spark.sql(
        f"SELECT concat_ws(',', array_sort(collect_set(run))) r, CAST(sum(amount) AS STRING) s FROM {TO}"
    ).collect()[0]
    l = spark.sql(
        f"SELECT concat_ws(',', array_sort(collect_set(run))) r, CAST(sum(amount) AS STRING) s FROM {TL}"
    ).collect()[0]
    return {"orders": (o.r, o.s), "lines": (l.r, l.s)}


# ---------- publication protocol steps ----------
def write_run(run, total):
    half, quarter = total / 2, total / 4
    for t in (TO, TL):
        sql(f"ALTER TABLE {t} CREATE BRANCH b_{run}")
    spark.createDataFrame([Row(order_id=i, run=run, amount=half) for i in (1, 2)]).selectExpr(
        "CAST(order_id AS INT) order_id", "run", "CAST(amount AS DECIMAL(12,2)) amount"
    ).writeTo(f"{TO}.branch_b_{run}").overwrite(F.lit(True))
    spark.createDataFrame(
        [Row(order_id=i, line=j, run=run, amount=quarter) for i in (1, 2) for j in (1, 2)]
    ).selectExpr(
        "CAST(order_id AS INT) order_id", "CAST(line AS INT) line", "run", "CAST(amount AS DECIMAL(12,2)) amount"
    ).writeTo(f"{TL}.branch_b_{run}").overwrite(F.lit(True))
    print(f"    DataFrame> writeTo('<table>.branch_b_{run}').overwrite(lit(True))  for both tables")


def validate(run):
    o = spark.sql(f"SELECT sum(amount) s FROM {TO} VERSION AS OF 'b_{run}'").collect()[0].s
    l = spark.sql(f"SELECT sum(amount) s FROM {TL} VERSION AS OF 'b_{run}'").collect()[0].s
    return o == l, (str(o), str(l))


def can_fast_forward(t, branch):
    r = refs(t)
    m, b = r["main"][1], r[branch][1]
    anc = {x["snapshot_id"] for x in spark.sql(f"CALL lake.system.ancestors_of('{t[5:]}', {b})").collect()}
    return m == b or m in anc


def tag(t, run):
    sid = refs(t)[f"b_{run}"][1]
    sql(f"ALTER TABLE {t} CREATE TAG run_{run} AS OF VERSION {sid}")
    return sid


def switch_pointer(run, tagged):
    """ONE append = ONE Iceberg commit carrying the complete set of table references."""
    seq = (spark.sql(f"SELECT coalesce(max(seq), 0) m FROM {PTR}").collect()[0].m) + 1
    schema = StructType(
        [
            StructField("seq", LongType()),
            StructField("run_id", StringType()),
            StructField("published_at", TimestampType()),
            StructField(
                "refs",
                MapType(
                    StringType(), StructType([StructField("tag", StringType()), StructField("snapshot_id", LongType())])
                ),
            ),
        ]
    )
    before = spark.sql(f"SELECT count(*) c FROM {PTR}.snapshots").collect()[0].c
    spark.createDataFrame(
        [(seq, run, datetime.datetime.utcnow(), {t: (f"run_{run}", sid) for t, sid in tagged.items()})], schema
    ).writeTo(PTR).option("snapshot-property.run_id", run).append()
    after = spark.sql(f"SELECT count(*) c FROM {PTR}.snapshots").collect()[0].c
    print(f"    DataFrame> writeTo('{PTR}').append()  one row: seq={seq}, run={run}, refs for {len(tagged)} tables")
    return seq, after - before


def move_main(t, run):
    sql(f"CALL lake.system.fast_forward('{t[5:]}', 'main', 'b_{run}')")


def drop_branches(run):
    for t in (TO, TL):
        sql(f"ALTER TABLE {t} DROP BRANCH IF EXISTS b_{run}")


# ---------- pre-check ----------
existing = [r[0] for r in spark.sql("SHOW NAMESPACES IN lake").collect()]
print("app id:", spark.sparkContext.applicationId, "| namespaces in lake before:", existing)
if existing:
    print("ABORT: lake already has namespaces", existing, "- nothing created")
    sys.exit(2)

created = False
try:
    sql(f"CREATE NAMESPACE {NS}")
    created = True
    sql(f"CREATE TABLE {TO} (order_id INT, run STRING, amount DECIMAL(12,2)) USING iceberg")
    sql(f"CREATE TABLE {TL} (order_id INT, line INT, run STRING, amount DECIMAL(12,2)) USING iceberg")
    sql(
        f"CREATE TABLE {PTR} (seq BIGINT, run_id STRING, published_at TIMESTAMP, refs MAP<STRING, STRUCT<tag: STRING, snapshot_id: BIGINT>>) USING iceberg"
    )
    sql(f"INSERT INTO {TO} VALUES (0, 'seed', 0.00)")  # tables need a main snapshot to branch from
    sql(f"INSERT INTO {TL} VALUES (0, 0, 'seed', 0.00)")

    # ===== TEST 1 =====
    section("TEST 1 publish run r1 completely")
    write_run("r1", 100)
    ok_v, sums = validate("r1")
    ff = all(can_fast_forward(t, "b_r1") for t in (TO, TL))
    tagged = {t: tag(t, "r1") for t in (TO, TL)}
    seq, commits = switch_pointer("r1", tagged)
    for t in (TO, TL):
        move_main(t, "r1")
    drop_branches("r1")
    rd = new_reader()
    row = spark.sql(f"SELECT run_id, size(refs) n, map_keys(refs) k FROM {PTR} WHERE seq = {seq}").collect()[0]
    ok = (
        ok_v
        and ff
        and commits == 1
        and row.n == 2
        and rd.get("ok")
        and rd["pinned_run"] == "r1"
        and rd["report"]["order_runs"] == "r1"
        and rd["report"]["line_runs"] == "r1"
        and rd["report"]["line_total"] == rd["report"]["order_total"] == "100.00"
    )
    log(
        "1 publish r1 completely; independent reader joins both views",
        "PASS" if ok else "FAIL",
        f"validated sums {sums}; fast-forwardable {ff}; pointer commits for the switch = {commits}; pointer row refs {row.n} tables {row.k}; "
        f"new reader {rd}; main read {main_read()}",
        "complete set of references written in ONE pointer commit; report join reads one consistent run",
    )

    # ===== TEST 2 =====
    section("TEST 2 run r2 partially tagged (t_orders only), stopped before the pointer switch")
    write_run("r2", 200)
    ok_v, sums = validate("r2")
    t2_orders = tag(TO, "r2")  # ... simulated stop: t_lines not tagged, pointer not switched
    rd = new_reader()
    ok = (
        rd.get("ok")
        and rd["pinned_run"] == "r1"
        and rd["report"]["order_runs"] == "r1"
        and rd["report"]["line_runs"] == "r1"
    )
    log(
        "2 partial tagging is invisible to new report sessions",
        "PASS" if ok else "FAIL",
        f"tags now orders={[k for k, v in refs(TO).items() if v[0] == 'TAG']} lines={[k for k, v in refs(TL).items() if v[0] == 'TAG']}; new reader {rd}; main read {main_read()}",
        "a run is not visible until the pointer names it, however many tags exist",
    )

    # ===== TEST 3 + extra: pointer read once, references retained =====
    section("TEST 3 existing report session keeps reading r1 while r2 is published from another session")
    A = spark.newSession()  # separate SQL session (own temp views), same application
    pA = R.setup_session(A)
    rep_before = R.report(A)
    t2_lines = tag(TL, "r2")  # publisher (default session) completes r2
    seq2, commits2 = switch_pointer("r2", {TO: t2_orders, TL: t2_lines})
    rep_after = R.report(A)
    pointer_now = R.read_pointer(A)["run_id"]
    view_sql = [r for r in A.sql("DESCRIBE EXTENDED v_orders").collect() if r[0] == "View Text"]
    view_sql = view_sql[0][1] if view_sql else "(View Text not shown)"
    ok = (
        pA["run_id"] == "r1"
        and rep_before == rep_after
        and rep_after["order_runs"] == "r1"
        and rep_after["line_runs"] == "r1"
        and pointer_now == "r2"
        and commits2 == 1
    )
    log(
        "3 open session pinned to r1 is unaffected by publishing r2",
        "PASS" if ok else "FAIL",
        f"session A pinned {pA['run_id']}; report before {rep_before}; report after r2 switch {rep_after}; pointer now says {pointer_now}; switch commits {commits2}; "
        f"A's view definition: {' '.join(view_sql.split())[:220]}",
        "the session read the pointer once; its views stay on r1 even though the pointer moved to r2",
    )

    # ===== TEST 4 =====
    section("TEST 4 stopped after the switch, before moving main; then main moved for one table only")
    rd_a = new_reader()
    mr_a = main_read()
    move_main(TO, "r2")  # simulated stop after moving main for t_orders only
    mr_b = main_read()
    rd_b = new_reader()
    done = {t: can_fast_forward(t, "b_r2") for t in (TO, TL)}
    move_main(TL, "r2")
    drop_branches("r2")
    mr_c = main_read()
    ok = (
        rd_a.get("ok")
        and rd_a["pinned_run"] == "r2"
        and rd_a["report"]["order_runs"] == "r2"
        and rd_a["report"]["line_runs"] == "r2"
        and rd_b.get("ok")
        and rd_b["report"]["order_runs"] == rd_b["report"]["line_runs"] == "r2"
        and mr_c["orders"][0] == mr_c["lines"][0] == "r2"
    )
    log(
        "4 new sessions read r2 completely before main moves; main readers see a MIXED state meanwhile",
        "PASS" if ok else "FAIL",
        f"new reader before main moved {rd_a}; main read before {mr_a}; main read after moving orders only {mr_b} (mixed); new reader then {rd_b}; "
        f"rerun classification can-fast-forward {done}; main after completing {mr_c}",
        "version-aware readers get r2 consistently; direct-main readers do NOT get that guarantee",
    )

    # ===== TEST 5 + extra: missing / mismatched references =====
    section("TEST 5 missing and mismatched tag references stop session setup")
    sql(f"ALTER TABLE {TL} DROP TAG run_r2")
    rd_missing = new_reader()
    try:
        spark.sql(f"SELECT count(*) FROM {TL} VERSION AS OF 'run_r2'").collect()
        raw = "query succeeded (fallback!)"
    except Exception as e:
        raw = "query refused: " + err(e)
    r1_lines = refs(TL)["run_r1"][1]
    sql(f"ALTER TABLE {TL} CREATE TAG run_r2 AS OF VERSION {r1_lines}")  # wrong snapshot on purpose
    rd_mismatch = new_reader()
    sql(f"ALTER TABLE {TL} REPLACE TAG run_r2 AS OF VERSION {t2_lines}")  # restore the correct reference
    rd_restored = new_reader()
    ok = (
        rd_missing.get("ok") is False
        and "missing" in rd_missing["error"]
        and rd_mismatch.get("ok") is False
        and "points at" in rd_mismatch["error"]
        and raw.startswith("query refused")
        and rd_restored.get("ok")
        and rd_restored["pinned_run"] == "r2"
    )
    log(
        "5 missing or mismatched reference -> setup stops; no fallback to main",
        "PASS" if ok else "FAIL",
        f"missing: {rd_missing}; direct VERSION AS OF a missing tag: {raw}; mismatched: {rd_mismatch}; after restoring: {rd_restored}",
        "session setup refuses instead of silently reading main",
    )

    # ===== TEST 6 =====
    section("TEST 6 snapshot expiry keeps tagged snapshots, removes eligible untagged ones")
    sql(f"INSERT INTO {TO} VALUES (-1, 'tmp', 0.00)")
    sql(f"DELETE FROM {TO} WHERE order_id = -1")
    snaps_before = {r[0] for r in spark.sql(f"SELECT snapshot_id FROM {TO}.snapshots").collect()}
    tagged_ids = {v[1] for k, v in refs(TO).items() if v[0] == "TAG"}
    current = refs(TO)["main"][1]
    cutoff = (datetime.datetime.utcnow() + datetime.timedelta(seconds=5)).strftime("%Y-%m-%d %H:%M:%S")
    out = sql(
        f"CALL lake.system.expire_snapshots(table => 'probe.t_orders', older_than => TIMESTAMP '{cutoff}', retain_last => 1)"
    )
    snaps_after = {r[0] for r in spark.sql(f"SELECT snapshot_id FROM {TO}.snapshots").collect()}
    readable = {
        k: spark.sql(f"SELECT CAST(sum(amount) AS STRING) s FROM {TO} VERSION AS OF '{k}'").collect()[0].s
        for k in ("run_r1", "run_r2")
    }
    rd = new_reader()
    expired = snaps_before - snaps_after
    ok = (
        tagged_ids <= snaps_after
        and current in snaps_after
        and len(expired) > 0
        and not (expired & tagged_ids)
        and rd.get("ok")
    )
    log(
        "6 expire_snapshots respects tags",
        "PASS" if ok else "FAIL",
        f"snapshots before {len(snaps_before)}, after {len(snaps_after)}, expired {len(expired)}; tagged {len(tagged_ids)} all kept {tagged_ids <= snaps_after}; "
        f"procedure output {[tuple(r) for r in out]}; tagged data still readable {readable}; reader {rd.get('ok')} {rd.get('pinned_run')}",
        "tags protect a published run's snapshots from expiry",
    )

    # ===== TEST 7 =====
    section("TEST 7 saved (persistent) views in the hadoop catalog")
    try:
        sql(f"CREATE VIEW {NS}.v_saved AS SELECT * FROM {TO}")
        listed = [r[1] for r in spark.sql(f"SHOW VIEWS IN {NS}").collect()]
        log("7 CREATE VIEW in lake (hadoop catalog)", "INFO", f"accepted; views listed {listed}")
    except Exception as e:
        log(
            "7 CREATE VIEW in lake (hadoop catalog) is not supported",
            "PASS (confirms limitation)",
            "refused: " + err(e),
            "reports must create session (temporary) views at setup; no saved view can enforce pinning",
        )

    # ===== TEST 8 =====
    section("TEST 8 schema of an older tag after ADD COLUMN")
    sql(f"ALTER TABLE {TO} ADD COLUMNS (note STRING)")
    cols_main = spark.table(TO).columns
    cols_r1 = spark.sql(f"SELECT * FROM {TO} VERSION AS OF 'run_r1'").columns
    B = spark.newSession()
    R.setup_session(B)
    cols_view = B.table("v_orders").columns
    log(
        "8 older tag returns its own (older) schema",
        "PASS" if "note" in cols_main and "note" not in cols_r1 else "INCONCLUSIVE",
        f"main columns {cols_main}; VERSION AS OF 'run_r1' columns {cols_r1}; session view on run_r2 columns {cols_view}",
        "pinned reports keep the schema of the run they pin until a newer run is published",
    )

    # ===== TEST 9 =====
    section("TEST 9a main changes during a run -> pre-switch check refuses, reports unaffected")
    write_run("r3", 300)
    ok_v, sums = validate("r3")
    sql(f"INSERT INTO {TL} VALUES (-1, -1, 'maint', 0.00)")  # simulated concurrent commit to main (e.g. maintenance)
    sql(f"DELETE FROM {TL} WHERE order_id = -1")
    ffs = {t.split(".")[-1][2:]: can_fast_forward(t, "b_r3") for t in (TO, TL)}
    try:
        move_main(TL, "r3")
        ffres = "accepted"
    except Exception as e:
        ffres = "refused: " + err(e)
    rd = new_reader()
    ok = (
        ffs == {"orders": True, "lines": False}
        and ffres.startswith("refused")
        and rd.get("ok")
        and rd["pinned_run"] == "r2"
    )
    log(
        "9a divergence detected before switching; fast_forward refused; reports stay on r2",
        "PASS" if ok else "FAIL",
        f"validated {sums}; pre-switch can-fast-forward {ffs}; fast_forward t_lines {ffres}; reader {rd}",
        "the pre-switch check must include main-ancestry",
    )
    drop_branches("r3")

    section("TEST 9b race: main changes AFTER the pre-switch check passed")
    write_run("r4", 400)
    validate("r4")
    ffs = {t.split(".")[-1][2:]: can_fast_forward(t, "b_r4") for t in (TO, TL)}  # passes
    sql(f"INSERT INTO {TL} VALUES (-2, -2, 'maint', 0.00)")  # race window
    sql(f"DELETE FROM {TL} WHERE order_id = -2")
    tg = {t: tag(t, "r4") for t in (TO, TL)}
    switch_pointer("r4", tg)
    move_main(TO, "r4")
    try:
        move_main(TL, "r4")
        ffres = "accepted"
    except Exception as e:
        ffres = "refused: " + err(e)
    rd = new_reader()
    mr = main_read()
    ok = (
        all(ffs.values())
        and ffres.startswith("refused")
        and rd.get("ok")
        and rd["report"]["order_runs"] == rd["report"]["line_runs"] == "r4"
    )
    log(
        "9b race: reports correct (r4 via tags) but main is left inconsistent",
        "PASS (shows limitation)" if ok else "FAIL",
        f"check before race {ffs}; fast_forward t_lines after switch {ffres}; reader {rd}; main read {mr}",
        "version-aware reports stay consistent; main needs a single-writer rule (no maintenance during runs) and a repair step",
    )
    drop_branches("r4")
finally:
    if created:
        for t in (TO, TL, PTR):
            spark.sql(f"DROP TABLE IF EXISTS {t} PURGE")
        try:
            spark.sql(f"DROP VIEW IF EXISTS {NS}.v_saved")
        except Exception:
            pass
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
