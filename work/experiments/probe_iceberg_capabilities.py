"""Isolated capability probe (approved 2026-12-14). Synthetic data only, namespace lake.probe only.
Not pipeline code. Tests: branches, month overwrite + MERGE on a branch, fast-forward publish, diverged main,
partial publication + rerun, snapshot summary properties, Parquet row_index. Cleans up only what it creates."""

import json
import os
import shutil
import sys
import urllib.request

from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("kk-probe-iceberg").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
APP = spark.sparkContext.applicationId
NS, T_EV, T_LN, T_UP = "lake.probe", "lake.probe.t_events", "lake.probe.t_lines", "lake.probe.t_unpart"
RI_DIR = "/tmp/probe_rowindex"
results = []


def log(test, status, observed):
    results.append((test, status))
    print(f"\n[{status}] {test}\n    observed: {observed}")


def q(sql):
    return spark.sql(sql).collect()


def refs(t):
    return {r["name"]: r["snapshot_id"] for r in q(f"SELECT name, snapshot_id FROM {t}.refs")}


def rows(t):
    return sorted(tuple(r) for r in q(f"SELECT * FROM {t}"))


def err(e):
    return f"{type(e).__name__}: {str(e).splitlines()[0][:300]}"


print("app id:", APP)
# ---------- pre-check: refuse to run if anything already exists ----------
existing = [r[0] for r in q("SHOW NAMESPACES IN lake")]
print("namespaces in lake before:", existing)
if "probe" in existing or os.path.exists(RI_DIR):
    print("ABORT: probe namespace or row-index folder already exists; nothing created")
    sys.exit(2)

created_ns = False
try:
    q(f"CREATE NAMESPACE {NS}")
    created_ns = True
    ts = lambda s: F.to_timestamp(F.lit(s))
    q(f"CREATE TABLE {T_EV} (id BIGINT, ts TIMESTAMP, v INT) USING iceberg PARTITIONED BY (months(ts))")
    q(f"CREATE TABLE {T_LN} (k STRING, ts TIMESTAMP, disc DECIMAL(12,2)) USING iceberg PARTITIONED BY (months(ts))")
    q(f"CREATE TABLE {T_UP} (k STRING, ts TIMESTAMP) USING iceberg")
    q(f"INSERT INTO {T_EV} VALUES (1, TIMESTAMP'2025-01-10 10:00:00', 10), (2, TIMESTAMP'2025-02-10 10:00:00', 20)")
    q(
        f"INSERT INTO {T_LN} VALUES ('a', TIMESTAMP'2025-01-10 10:00:00', 0.00), ('b', TIMESTAMP'2025-02-10 10:00:00', 0.00)"
    )
    q(f"INSERT INTO {T_UP} VALUES ('a', TIMESTAMP'2025-01-10 10:00:00'), ('b', TIMESTAMP'2025-02-10 10:00:00')")
    main0_ev, main0_ln = refs(T_EV)["main"], refs(T_LN)["main"]

    # ---------- 1. create and write to a branch ----------
    try:
        q(f"ALTER TABLE {T_EV} CREATE BRANCH audit_run1")
        q(f"ALTER TABLE {T_LN} CREATE BRANCH audit_run1")
        spark.createDataFrame([Row(id=3, v=30)]).withColumn("ts", ts("2025-02-20 10:00:00")).select(
            "id", "ts", "v"
        ).writeTo(f"{T_EV}.branch_audit_run1").append()
        main_rows, br_rows = rows(T_EV), rows(f"{T_EV}.branch_audit_run1")
        ok = len(main_rows) == 2 and len(br_rows) == 3 and refs(T_EV)["main"] == main0_ev
        log(
            "1 create branch + DataFrame append to branch",
            "PASS" if ok else "FAIL",
            f"main rows={len(main_rows)} (unchanged snapshot={refs(T_EV)['main'] == main0_ev}), branch rows={len(br_rows)}, refs={refs(T_EV)}",
        )
    except Exception as e:
        log("1 create branch + DataFrame append to branch", "FAIL", err(e))

    # ---------- 2. month replacement and MERGE on the branch ----------
    try:
        feb = (F.col("ts") >= ts("2025-02-01")) & (F.col("ts") < ts("2025-03-01"))
        spark.createDataFrame([Row(id=20, v=200)]).withColumn("ts", ts("2025-02-15 10:00:00")).select(
            "id", "ts", "v"
        ).writeTo(f"{T_EV}.branch_audit_run1").overwrite(feb)
        after_feb = rows(f"{T_EV}.branch_audit_run1")
        log(
            "2a overwrite(Feb predicate) on branch replaces exactly February",
            "PASS" if [r[0] for r in after_feb] == [1, 20] else "FAIL",
            f"branch ids now {[r[0] for r in after_feb]}; main ids {[r[0] for r in rows(T_EV)]}",
        )
    except Exception as e:
        log("2a overwrite(Feb predicate) on branch", "FAIL", err(e))
    try:
        jan = (F.col("ts") >= ts("2025-01-01")) & (F.col("ts") < ts("2025-02-01"))
        spark.createDataFrame([], "id BIGINT, ts TIMESTAMP, v INT").writeTo(f"{T_EV}.branch_audit_run1").overwrite(jan)
        ids = [r[0] for r in rows(f"{T_EV}.branch_audit_run1")]
        log(
            "2b overwrite(Jan predicate) with an EMPTY result removes January (ADR-002 claim)",
            "PASS" if ids == [20] else "FAIL",
            f"branch ids now {ids}",
        )
    except Exception as e:
        log("2b overwrite with empty result", "FAIL", err(e))
    try:
        half = (F.col("ts") >= ts("2025-02-01")) & (F.col("ts") < ts("2025-02-12"))
        spark.createDataFrame([], "id BIGINT, ts TIMESTAMP, v INT").writeTo(f"{T_EV}.branch_audit_run1").overwrite(half)
        log(
            "2c overwrite with a predicate NOT aligned to partitions",
            "INFO",
            f"accepted; branch ids now {[r[0] for r in rows(f'{T_EV}.branch_audit_run1')]}",
        )
    except Exception as e:
        log("2c overwrite with a predicate NOT aligned to partitions", "INFO", "refused: " + err(e))
    try:
        jan_up = (F.col("ts") >= ts("2025-01-01")) & (F.col("ts") < ts("2025-02-01"))
        spark.createDataFrame([Row(k="a2")]).withColumn("ts", ts("2025-01-11 10:00:00")).writeTo(T_UP).overwrite(jan_up)
        log(
            "2d overwrite(month) on an UNPARTITIONED table (ADR-002 coupling)",
            "INFO",
            f"accepted; rows now {rows(T_UP)}",
        )
    except Exception as e:
        log("2d overwrite(month) on an UNPARTITIONED table (ADR-002 coupling)", "INFO", "refused: " + err(e))
    try:
        spark.createDataFrame([Row(k="b", disc="5.00")]).createOrReplaceTempView("corr")
        q(
            f"MERGE INTO {T_LN}.branch_audit_run1 t USING corr s ON t.k = s.k WHEN MATCHED THEN UPDATE SET t.disc = CAST(s.disc AS DECIMAL(12,2))"
        )
        br, mn = rows(f"{T_LN}.branch_audit_run1"), rows(T_LN)
        ok = [str(r[2]) for r in br] == ["0.00", "5.00"] and [str(r[2]) for r in mn] == ["0.00", "0.00"]
        log(
            "2e SQL MERGE into branch identifier (t.branch_x)",
            "PASS" if ok else "FAIL",
            f"branch disc {[str(r[2]) for r in br]}, main disc {[str(r[2]) for r in mn]}",
        )
    except Exception as e:
        log("2e SQL MERGE into branch identifier", "FAIL", err(e))

    # ---------- 3. publish branch to main ----------
    try:
        br_ev = refs(T_EV)["audit_run1"]
        out = q("CALL lake.system.fast_forward('probe.t_events', 'main', 'audit_run1')")
        q("CALL lake.system.fast_forward('probe.t_lines', 'main', 'audit_run1')")
        hist = q(f"SELECT snapshot_id FROM {T_EV}.history ORDER BY made_current_at")
        before = rows(f"{T_LN} VERSION AS OF {main0_ln}")
        ok = refs(T_EV)["main"] == br_ev and [r[0] for r in rows(T_EV)] == [20]
        log(
            "3 fast_forward publishes branch to main; branch commits become main history",
            "PASS" if ok else "FAIL",
            f"procedure output {[tuple(r) for r in out]}; main==branch {refs(T_EV)['main'] == br_ev}; main ids {[r[0] for r in rows(T_EV)]}; "
            f"history length {len(hist)}; t_lines before (VERSION AS OF pre-branch) disc {[str(r[2]) for r in before]} vs now {[str(r[2]) for r in rows(T_LN)]}",
        )
    except Exception as e:
        log("3 fast_forward publish", "FAIL", err(e))

    # ---------- 4. main changes after the branch was created ----------
    try:
        q(f"ALTER TABLE {T_EV} CREATE BRANCH audit_run2")
        spark.createDataFrame([Row(id=4, v=40)]).withColumn("ts", ts("2025-03-05 10:00:00")).select(
            "id", "ts", "v"
        ).writeTo(f"{T_EV}.branch_audit_run2").append()
        q(f"INSERT INTO {T_EV} VALUES (99, TIMESTAMP'2025-03-06 10:00:00', 990)")  # someone writes to main directly
        main_before = refs(T_EV)["main"]
        try:
            out = q("CALL lake.system.fast_forward('probe.t_events', 'main', 'audit_run2')")
            log(
                "4 fast_forward after main diverged",
                "FAIL",
                f"was accepted ({[tuple(r) for r in out]}); main ids {[r[0] for r in rows(T_EV)]}",
            )
        except Exception as e2:
            log(
                "4 fast_forward after main diverged is refused, main untouched",
                "PASS" if refs(T_EV)["main"] == main_before else "FAIL",
                f"refused: {err(e2)}; main unchanged {refs(T_EV)['main'] == main_before}; branch ids {[r[0] for r in rows(f'{T_EV}.branch_audit_run2')]}",
            )
        q(f"ALTER TABLE {T_EV} DROP BRANCH audit_run2")
    except Exception as e:
        log("4 diverged main", "FAIL", err(e))

    # ---------- 5. partial publication ----------
    try:
        for t in (T_EV, T_LN):
            q(f"ALTER TABLE {t} CREATE BRANCH audit_run3")
        spark.createDataFrame([Row(id=5, v=50)]).withColumn("ts", ts("2025-04-05 10:00:00")).select(
            "id", "ts", "v"
        ).writeTo(f"{T_EV}.branch_audit_run3").append()
        q(f"INSERT INTO {T_LN}.branch_audit_run3 VALUES ('c', TIMESTAMP'2025-04-05 10:00:00', 0.00)")
        q("CALL lake.system.fast_forward('probe.t_events', 'main', 'audit_run3')")
        # simulated crash here: t_lines is NOT published
        state = {t.split(".")[-1]: (refs(t)["main"] == refs(t)["audit_run3"]) for t in (T_EV, T_LN)}
        log(
            "5 partial publication leaves tables at different runs (no multi-table atomicity, Hadoop catalog)",
            "PASS" if state == {"t_events": True, "t_lines": False} else "FAIL",
            f"published? {state}; t_events max id {max(r[0] for r in rows(T_EV))}; t_lines keys {[r[0] for r in rows(T_LN)]}",
        )
    except Exception as e:
        log("5 partial publication", "FAIL", err(e))

    # ---------- 6. rerun identifies and completes the interrupted publication ----------
    try:
        decisions = {}
        for t in (T_EV, T_LN):
            r = refs(t)
            m, b = r["main"], r["audit_run3"]
            anc = {x["snapshot_id"] for x in q(f"CALL lake.system.ancestors_of('{t.replace('lake.', '')}', {b})")}
            decisions[t.split(".")[-1]] = (
                "already published" if m == b else ("can fast-forward" if m in anc else "diverged: stop")
            )
        q("CALL lake.system.fast_forward('probe.t_events', 'main', 'audit_run3')")  # repeat on already-published table
        q("CALL lake.system.fast_forward('probe.t_lines', 'main', 'audit_run3')")
        done = all(refs(t)["main"] == refs(t)["audit_run3"] for t in (T_EV, T_LN))
        ok = decisions == {"t_events": "already published", "t_lines": "can fast-forward"} and done
        log(
            "6 rerun reads refs, classifies each table, repeat fast_forward is a no-op, completes the rest",
            "PASS" if ok else "FAIL",
            f"classification {decisions}; all published after rerun {done}",
        )
        for t in (T_EV, T_LN):
            for b in ("audit_run1", "audit_run3"):
                q(f"ALTER TABLE {t} DROP BRANCH IF EXISTS {b}")
        print("    branches left:", {t.split(".")[-1]: list(refs(t)) for t in (T_EV, T_LN)})
    except Exception as e:
        log("6 rerun of publication", "FAIL", err(e))

    # ---------- 7. snapshot summaries: app id + custom run id ----------
    try:
        spark.createDataFrame([Row(id=7, v=70)]).withColumn("ts", ts("2025-05-05 10:00:00")).select(
            "id", "ts", "v"
        ).writeTo(T_EV).option("snapshot-property.run_id", "probe-run-df").append()
        s_df = q(f"SELECT summary FROM {T_EV}.snapshots ORDER BY committed_at DESC LIMIT 1")[0][0]
        spark.conf.set("spark.sql.iceberg.snapshot-property.run_id", "probe-run-merge")
        q(
            f"MERGE INTO {T_LN} t USING corr s ON t.k = s.k WHEN MATCHED THEN UPDATE SET t.disc = CAST(7.00 AS DECIMAL(12,2))"
        )
        spark.conf.unset("spark.sql.iceberg.snapshot-property.run_id")
        s_mg = q(f"SELECT summary FROM {T_LN}.snapshots ORDER BY committed_at DESC LIMIT 1")[0][0]
        q(
            f"INSERT INTO {T_LN} VALUES ('d', TIMESTAMP'2025-05-06 10:00:00', 0.00)"
        )  # after unset: must NOT carry run_id
        s_after = q(f"SELECT summary FROM {T_LN}.snapshots ORDER BY committed_at DESC LIMIT 1")[0][0]
        keys = lambda s: {k: s[k] for k in ("spark.app.id", "run_id", "operation") if k in s}
        ok = (
            s_df.get("spark.app.id") == APP
            and s_df.get("run_id") == "probe-run-df"
            and s_mg.get("spark.app.id") == APP
            and s_mg.get("run_id") == "probe-run-merge"
            and "run_id" not in s_after
        )
        log(
            "7 snapshot summary carries spark.app.id and custom run_id (DataFrame option; SQL MERGE via session property)",
            "PASS" if ok else "FAIL",
            f"DataFrame append {keys(s_df)}; MERGE {keys(s_mg)}; later INSERT after unset {keys(s_after)}",
        )
    except Exception as e:
        log("7 snapshot properties", "FAIL", err(e))

    # ---------- 8. Parquet row_index metadata ----------
    try:
        df = spark.createDataFrame(
            [Row(id=i % 1000, payload="same" if i % 1000 == 0 else f"p{i}") for i in range(30000)]
        ).coalesce(1)
        df.write.option("parquet.block.size", 65536).parquet(RI_DIR)
        f = [x for x in os.listdir(RI_DIR) if x.endswith(".parquet")]
        sel = lambda d: d.select(
            "id", "payload", F.col("_metadata.file_name").alias("fn"), F.col("_metadata.row_index").alias("ri")
        )
        a = sel(spark.read.parquet(RI_DIR))
        spark.conf.set("spark.sql.files.maxPartitionBytes", "65536")
        b = sel(spark.read.parquet(RI_DIR))
        nparts = b.rdd.getNumPartitions()
        spark.conf.unset("spark.sql.files.maxPartitionBytes")
        diff = (
            a.join(b, ["fn", "ri"], "full_outer")
            .where((a.id.isNull()) | (b.id.isNull()) | (a.payload != b.payload))
            .count()
        )
        uniq = a.select("fn", "ri").distinct().count()
        dups = a.where("payload = 'same' AND id = 0")
        dup_ri = sorted(r[0] for r in dups.select("ri").collect())
        rg = "?"
        try:
            import pyarrow.parquet as pq

            rg = pq.ParquetFile(os.path.join(RI_DIR, f[0])).num_row_groups
        except Exception:
            pass
        try:
            spark.read.csv("file:///etc/hostname").select(F.col("_metadata.row_index")).collect()
            csv = "available"
        except Exception as e3:
            csv = "not available: " + err(e3)[:160]
        ok = diff == 0 and uniq == 30000 and len(set(dup_ri)) == len(dup_ri) == 30
        log(
            "8 Parquet _metadata.row_index: unique per row, identical across two reads with different splitting, distinct for identical rows",
            "PASS" if ok else "FAIL",
            f"files {len(f)}, row groups {rg}, read B partitions {nparts}; rows 30000, distinct (file,row_index) {uniq}; mismatches between reads {diff}; "
            f"30 identical rows got row_index {dup_ri[:5]}...; CSV row_index {csv}",
        )
    except Exception as e:
        log("8 row_index", "FAIL", err(e))

    # ---------- 9a. monitoring API sees this live application ----------
    try:
        apps = json.load(urllib.request.urlopen("http://localhost:4040/api/v1/applications", timeout=5))
        log(
            "9a monitoring API (port 4040) lists this live application",
            "PASS" if any(a["id"] == APP for a in apps) else "FAIL",
            f"{[(a['id'], a['name'], a['attempts'][0].get('completed')) for a in apps]}",
        )
    except Exception as e:
        log("9a monitoring API", "FAIL", err(e))
finally:
    # ---------- cleanup: only what this probe created ----------
    if created_ns:
        for t in (T_EV, T_LN, T_UP):
            q(f"DROP TABLE IF EXISTS {t} PURGE")
        q(f"DROP NAMESPACE IF EXISTS {NS}")
    shutil.rmtree(RI_DIR, ignore_errors=True)
    print(
        "\ncleanup: namespaces in lake now:",
        [r[0] for r in q("SHOW NAMESPACES IN lake")],
        "| warehouse/probe exists:",
        os.path.exists("/home/jovyan/lake/warehouse/probe"),
        "| row-index dir exists:",
        os.path.exists(RI_DIR),
    )
    print("SUMMARY:", results)
    spark.stop()
