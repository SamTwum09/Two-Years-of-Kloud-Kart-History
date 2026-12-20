"""Version-aware reporting probe (approved 2026-12-14), lake.probe only, synthetic data.
Shared 'report session' logic: read the publication pointer ONCE, verify every referenced tag, pin session views.
Run standalone (spark-submit) it acts as an independent new report session and prints one JSON line."""

import json
import sys

POINTER = "lake.probe.published_runs"
TABLES = {"v_orders": "lake.probe.t_orders", "v_lines": "lake.probe.t_lines"}


class SessionSetupError(Exception):
    pass


def read_pointer(spark):
    spark.sql(f"REFRESH TABLE {POINTER}")  # avoid a stale cached table object
    rows = spark.sql(f"SELECT seq, run_id, refs FROM {POINTER} ORDER BY seq DESC LIMIT 1").collect()
    if not rows:
        raise SessionSetupError("no published run in pointer table")
    r = rows[0]
    return {
        "seq": r["seq"],
        "run_id": r["run_id"],
        "refs": {k: (v["tag"], v["snapshot_id"]) for k, v in r["refs"].items()},
    }


def setup_session(spark):
    """Read pointer once, verify each tag exists and points at the recorded snapshot, then pin temp views.
    Never falls back to main: any problem raises SessionSetupError."""
    p = read_pointer(spark)
    if set(p["refs"]) != set(TABLES.values()):
        raise SessionSetupError(f"pointer run {p['run_id']} does not reference every table: {sorted(p['refs'])}")
    for view, table in TABLES.items():
        tag, sid = p["refs"][table]
        spark.sql(f"REFRESH TABLE {table}")
        found = {
            r["name"]: r["snapshot_id"]
            for r in spark.sql(f"SELECT name, snapshot_id FROM {table}.refs WHERE type = 'TAG'").collect()
        }
        if tag not in found:
            raise SessionSetupError(f"{table}: tag {tag} named by run {p['run_id']} is missing")
        if found[tag] != sid:
            raise SessionSetupError(f"{table}: tag {tag} points at {found[tag]}, pointer recorded {sid}")
        stmt = f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT * FROM {table} VERSION AS OF '{tag}'"
        print("    SQL> " + stmt, flush=True)
        spark.sql(stmt)
    return p


def report(spark):
    """A report joining both pinned views: which run each table came from, and whether the totals agree."""
    r = spark.sql("""
        SELECT concat_ws(',', array_sort(collect_set(o.run))) AS order_runs,
               concat_ws(',', array_sort(collect_set(l.run))) AS line_runs,
               count(*) AS joined_rows,
               CAST(sum(l.amount) AS STRING) AS line_total,
               (SELECT CAST(sum(amount) AS STRING) FROM v_orders) AS order_total
        FROM v_orders o JOIN v_lines l ON o.order_id = l.order_id""").collect()[0]
    return r.asDict()


if __name__ == "__main__":
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("kk-probe-reader").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        p = setup_session(spark)
        print(
            "READER_RESULT "
            + json.dumps({"ok": True, "pinned_run": p["run_id"], "seq": p["seq"], "report": report(spark)}),
            flush=True,
        )
        code = 0
    except SessionSetupError as e:
        print("READER_RESULT " + json.dumps({"ok": False, "error": str(e)}), flush=True)
        code = 3
    spark.stop()
    sys.exit(code)
