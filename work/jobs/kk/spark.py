"""Kloud Kart Module 5A: one way to create a Spark session, read raw files and write Iceberg tables.

- get_spark(app, write=False): session in UTC; refuses to continue if the `lake` Iceberg catalog is not
  configured exactly as expected (spark-defaults.conf). write=True first runs the single-writer
  self-check, so a write job not started by jobs/launch.py stops before Spark starts.
- Lock helpers (proc_info, lock_fd_holders, locked_holders, pidfd_open, ...): read-only /proc inspection shared
  with jobs/launch.py.
- read_raw(): reads a raw variant with its EXPLICIT schema from kk/schemas.py. No inference,
  no merging. CSVs are read as strings with the header checked against the schema and
  malformed rows raising an error (FAILFAST), never turned into nulls.
  IMPORTANT: Spark fills a missing or renamed Parquet column with nulls without complaint,
  so every job must run the raw-schema gate (check_raw_schemas.py) BEFORE calling read_raw().

Self-tests (no Iceberg writes; raw data only read):
    spark-submit /home/jovyan/work/jobs/kk/spark.py --self-test            every decoded value vs an independent reader
    spark-submit /home/jovyan/work/jobs/kk/spark.py --self-test-negative   planted discrepancies in /tmp copies must be caught
"""

import csv
import ctypes
import datetime as dt
import json
import math
import os
import platform
import re
import shutil
import signal
import sys
from collections import Counter
from decimal import Decimal, InvalidOperation

# pyspark and pyarrow are imported inside the functions that use them: jobs/launch.py imports this module for its
# lock helpers and must start without loading either library.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # make `kk` importable
from kk import config, schemas  # noqa: E402


# ------------------------------------------------------------------ single-writer lock helpers
# Used by the write self-check below and by jobs/launch.py. They only READ /proc and the lock file;
# they never take the lock (taking it even briefly could make a real launch report BUSY).
def proc_info(pid):
    """{'pid','ppid','pgid','sid','comm','start'} from /proc/<pid>/stat, or None if the process is gone.
    'start' is the start time in clock ticks since boot: with the PID it identifies one process
    (a reused PID gets a different start time)."""
    try:
        with open(f"/proc/{pid}/stat") as fh:
            raw = fh.read()
    except OSError:
        return None
    rest = raw[raw.rindex(")") + 2 :].split()  # fields 3.. of proc(5); comm may contain spaces
    return {
        "pid": int(pid),
        "ppid": int(rest[1]),
        "pgid": int(rest[2]),
        "sid": int(rest[3]),
        "comm": raw[raw.index("(") + 1 : raw.rindex(")")],
        "start": int(rest[19]),
    }


def proc_cmdline(pid):
    """The command line of a process as one string (empty if the process is gone)."""
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as fh:
            return fh.read().replace(b"\0", b" ").decode(errors="replace").strip()
    except OSError:
        return ""


def all_pids():
    """Every PID currently listed in /proc."""
    return [int(d) for d in os.listdir("/proc") if d.isdigit()]


def lock_identity(path=None):
    """(device, inode) of the lock file: what a descriptor must point at to be a descriptor of the lock."""
    st = os.stat(path or config.LOCK_PATH)
    return st.st_dev, st.st_ino


def lock_fd_holders(path=None):
    """PIDs that have the lock file open (matched by device and inode, not by name)."""
    ident, out = lock_identity(path), []
    for pid in all_pids():
        try:
            for fd in os.listdir(f"/proc/{pid}/fd"):
                try:
                    st = os.stat(f"/proc/{pid}/fd/{fd}")
                except OSError:
                    continue
                if (st.st_dev, st.st_ino) == ident:
                    out.append(pid)
                    break
        except OSError:
            continue
    return out


def locked_holders(path=None):
    """PIDs whose descriptor for the lock file CARRIES the exclusive flock, read from /proc/<pid>/fdinfo
    ("lock: ... FLOCK ADVISORY WRITE ..."). The kernel lists a flock there for every descriptor that shares
    the locked open file, so it shows the JVM as holder even after the launcher that took the lock died.
    Not /proc/locks: on this kernel (6.18, WSL2) a flock whose locking process has died is HIDDEN from
    /proc/locks while still enforced (task52_output.txt). Read-only; never takes the lock."""
    ident, out = lock_identity(path), []
    for pid in all_pids():
        try:
            fds = os.listdir(f"/proc/{pid}/fd")
        except OSError:
            continue
        for fd in fds:
            try:
                st = os.stat(f"/proc/{pid}/fd/{fd}")
                if (st.st_dev, st.st_ino) != ident:
                    continue
                with open(f"/proc/{pid}/fdinfo/{fd}") as fh:
                    holds = any(line.startswith("lock:") and " FLOCK " in line and " WRITE " in line for line in fh)
                if holds:
                    out.append(pid)
                    break
            except OSError:
                continue
    return out


# pidfd: a handle to ONE process that a later process re-using the same PID can never match. This
# container's Python build lacks os.pidfd_open / signal.pidfd_send_signal (checked in task52_output.txt), so the
# kernel calls are made directly (syscall numbers are the same on x86_64 and aarch64).
_SYS_PIDFD_OPEN, _SYS_PIDFD_SEND_SIGNAL = 434, 424


def pidfd_open(pid):
    """A pidfd for pid (os.pidfd_open when available, else the raw syscall)."""
    if hasattr(os, "pidfd_open"):
        return os.pidfd_open(pid)
    if platform.machine() not in ("x86_64", "aarch64"):
        raise OSError(f"pidfd syscall numbers unknown for {platform.machine()}")
    libc = ctypes.CDLL(None, use_errno=True)
    fd = libc.syscall(_SYS_PIDFD_OPEN, int(pid), 0)
    if fd < 0:
        e = ctypes.get_errno()
        raise OSError(e, os.strerror(e))
    return fd


def pidfd_send_signal(pidfd, sig):
    """Send sig through a pidfd, so it can only reach the process the pidfd was opened for."""
    if hasattr(signal, "pidfd_send_signal"):
        return signal.pidfd_send_signal(pidfd, sig)
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.syscall(_SYS_PIDFD_SEND_SIGNAL, int(pidfd), int(sig), None, 0) < 0:
        e = ctypes.get_errno()
        raise OSError(e, os.strerror(e))


def ancestors(pid):
    """PIDs of the parent, grandparent, ... of pid, up to PID 1."""
    out, info = [], proc_info(pid)
    while info and info["ppid"] > 0:
        out.append(info["ppid"])
        info = proc_info(info["ppid"])
    return out


def write_self_check():
    """Operational safeguard (NOT a security boundary): a WRITE job must have been started by
    jobs/launch.py. Runs before any SparkSession exists. Refuses (exit 77) unless:
      1. the launcher's run id and token are in this process's environment,
      2. the lock file names the same run id and token,
      3. the lock is currently held (some descriptor of the lock file carries the flock),
      4. one of this process's ancestors holds such a LOCKED descriptor (the inherited one).
    Anyone in the container can read the token, and a notebook can still build its own SparkSession
    and write: this check stops ACCIDENTAL direct runs of our write jobs, nothing more."""

    def refuse(why):
        """Stop before Spark starts: the job was not started by the launcher."""
        print(
            f"[kk self-check] REFUSED: {why}. Write jobs must be started with jobs/launch.py. "
            f"No Spark session was created.",
            file=sys.stderr,
            flush=True,
        )
        raise SystemExit(config.EXIT_SELF_CHECK)

    run_id, token = os.environ.get(config.ENV_RUN_ID), os.environ.get(config.ENV_RUN_TOKEN)
    if not run_id or not token:
        refuse("no launcher run id/token in the environment")
    try:
        with open(config.LOCK_PATH) as fh:
            owner = json.loads(fh.read() or "{}")
    except (OSError, ValueError) as e:
        refuse(f"cannot read the lock file ({type(e).__name__})")
    if owner.get("run_id") != run_id or owner.get("token") != token:
        refuse("run id/token do not match the lock file")
    holders = set(locked_holders())
    if not holders:
        refuse("the writer lock is not held")
    mine = [p for p in ancestors(os.getpid()) if p in holders]
    if not mine:
        refuse("no ancestor process holds the writer lock")
    print(
        f"[kk self-check] PASS: run {run_id}; lock held by ancestor(s) {[(p, proc_info(p)['comm']) for p in mine]}",
        file=sys.stderr,
        flush=True,
    )


def get_spark(app_name: str, write: bool = False):
    """Spark session in UTC with the expected `lake` catalog.
    write=False (default): read-only use, no lock needed.
    write=True: runs write_self_check() FIRST, so an improperly started write job stops before Spark starts."""
    if write:
        write_self_check()
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", config.SESSION_TIMEZONE)
        .getOrCreate()
    )
    expected = {
        f"spark.sql.catalog.{config.CATALOG}": "org.apache.iceberg.spark.SparkCatalog",
        f"spark.sql.catalog.{config.CATALOG}.type": config.CATALOG_TYPE,
        f"spark.sql.catalog.{config.CATALOG}.warehouse": config.WAREHOUSE,
        "spark.sql.session.timeZone": config.SESSION_TIMEZONE,
    }
    wrong = {k: (v, spark.conf.get(k, None)) for k, v in expected.items() if spark.conf.get(k, None) != v}
    if wrong:
        spark.stop()
        raise config.ConfigError(f"Spark configuration differs from what the project expects: {wrong}")
    return spark


class TableSchemaMismatch(RuntimeError):
    """An existing Iceberg table's columns differ from the declaration in kk/schemas.py CURATED."""


def schema_pairs(struct):
    """[(column, Spark type string)] of a schema, in order: the form the declarations in kk/schemas.py use."""
    return [(f.name, f.dataType.simpleString()) for f in struct.fields]


def ensure_table(spark, table, declared):
    """CREATE TABLE IF NOT EXISTS with the declared columns; stop (TableSchemaMismatch) if an existing table differs.
    Creating an empty table is a metadata change only: it adds no snapshot and no rows."""
    ddl = ", ".join(f"`{c}` {t}" for c, t in declared)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({ddl}) USING iceberg")
    existing = schema_pairs(spark.table(table).schema)
    if existing != list(declared):
        raise TableSchemaMismatch(f"{table}: existing columns {existing} differ from the declared {list(declared)}")


def replace_table(spark, table, df, declared, run_id, snapshot_props=None):
    """Replace ALL rows of an Iceberg table in ONE commit tagged with the run (snapshot property run_id).
    1. CREATE TABLE IF NOT EXISTS with the declared columns.
    2. Stop (TableSchemaMismatch) if the existing table's columns differ from the declaration, or if the
       DataFrame doesn't match it exactly: nothing is written.
    3. writeTo(...).overwrite(TRUE) with snapshot property run_id (+ any extra properties): one atomic commit.
    Returns the new snapshot id. Callers hold the writer lock (launcher + get_spark(write=True))."""
    from pyspark.sql import functions as F

    ensure_table(spark, table, declared)
    if schema_pairs(df.schema) != list(declared):
        raise TableSchemaMismatch(
            f"{table}: the built data {schema_pairs(df.schema)} differs from the declared {list(declared)}"
        )
    w = df.writeTo(table).option("snapshot-property.run_id", run_id)
    for k, v in (snapshot_props or {}).items():
        w = w.option(f"snapshot-property.{k}", str(v))
    w.overwrite(F.lit(True))
    return latest_snapshot(spark, table)


def latest_snapshot(spark, table):
    """The most recently committed snapshot. Used right after this job's own commit: the writer lock guarantees no
    other commit in between, so it is the snapshot that commit created."""
    return spark.sql(f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1").collect()[0][0]


def current_snapshot(spark, table):
    """The snapshot the table's `main` branch points to: what a plain read of the table returns. Not the newest committed
    snapshot, which after a rollback is no longer the current one (task96_output.txt, T4)."""
    rows = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").collect()
    if not rows:
        raise RuntimeError(f"{table} has no current snapshot")
    return rows[0][0]


def published_versions(succeeded_runs):
    """(run_id, {table: snapshot_id}) from successful runs' (run_id, stage, mode, snapshot_ids) in time order.

    A full rebuild of every stage sets every table; a later month or single-stage run replaces only the tables it wrote.
    Runs that did not succeed are not listed, so the versions they wrote are not chosen directly. One limit: a month
    run made after a failed full rebuild, instead of repeating it, writes on top of the part-written tables, so its
    versions can hold some of the failed run's rows. (None, {}) if there has been no successful full rebuild.
    """
    run_id, versions = None, {}
    for this_run, stage, mode, snapshot_ids in succeeded_runs:
        if stage == "all" and mode == "full":
            versions = {}
        elif not versions:
            continue
        run_id = this_run
        versions.update(json.loads(snapshot_ids))
    return run_id, versions


def pin_published_run(spark, namespace=config.NAMESPACE):
    """For a report session (ADR-002): temporary views pinned_<table>, all as of the last successful run.

    The run log is the publication pointer: each successful run records its tables' snapshot ids in one commit. Stops
    with an error, creating no view, if a recorded snapshot has been expired; it never falls back to the current table.
    Read-only, takes no lock. Returns the run id.
    """
    base = f"{config.CATALOG}.{namespace}"
    spark.sql(f"REFRESH TABLE {base}.pipeline_runs")
    rows = spark.sql(
        f"SELECT run_id, stage, mode, snapshot_ids FROM {base}.pipeline_runs "
        f"WHERE event = 'succeeded' ORDER BY event_at"
    ).collect()
    run_id, versions = published_versions(tuple(r) for r in rows)
    if not versions:
        raise RuntimeError(f"{base} has no successful full rebuild to read from")
    missing = []
    for table, snapshot in versions.items():
        spark.sql(f"REFRESH TABLE {base}.{table}")
        if not spark.sql(f"SELECT 1 FROM {base}.{table}.snapshots WHERE snapshot_id = {snapshot}").collect():
            missing.append(f"{table} ({snapshot})")
    if missing:
        raise RuntimeError(f"run {run_id} can't be read: snapshot expired for {', '.join(missing)}")
    for table, snapshot in versions.items():
        source = f"{base}.{table} VERSION AS OF {snapshot}"
        spark.sql(f"CREATE OR REPLACE TEMP VIEW pinned_{table} AS SELECT * FROM {source}")
    return run_id


def append_rows(spark, table, df, declared, run_id):
    """APPEND rows to an append-only Iceberg table in ONE commit tagged with the run (reconciliation_log,
    pipeline_runs). Same schema checks as replace_table; existing rows are never touched. Returns the new snapshot id."""
    ensure_table(spark, table, declared)
    if schema_pairs(df.schema) != list(declared):
        raise TableSchemaMismatch(
            f"{table}: the built data {schema_pairs(df.schema)} differs from the declared {list(declared)}"
        )
    df.writeTo(table).option("snapshot-property.run_id", run_id).append()
    return latest_snapshot(spark, table)


def read_raw(spark, variant_name: str, paths):
    """Read raw files of ONE known variant with its explicit schema."""
    v = schemas.BY_NAME[variant_name]
    reader = spark.read.schema(schemas.spark_schema(v))
    if v.fmt == "parquet":
        return reader.parquet(*[str(p) for p in paths])
    return (
        reader.option("header", "true")
        .option("enforceSchema", "false")
        .option("mode", "FAILFAST")
        .csv([str(p) for p in paths])
    )


# ------------------------------------------------------------------ self-test (read-only)
# Spark must DECODE every value of every column, and each value must equal what an
# independent reader (pyarrow for Parquet, Python's csv module for CSV) gets from the same file.
TS_FMT_SPARK, TS_FMT_PY = "yyyy-MM-dd HH:mm:ss.SSSSSS", "%Y-%m-%d %H:%M:%S.%f"
ROW_KEYS = {
    "clickstream_legacy": ("event_id",),
    "clickstream_new": ("event_id",),
    "orders_v1": ("order_id", "line_no"),
    "orders_v2": ("order_id", "line_no"),
    "products": ("product_id",),
    "promotions": ("promo_code",),
    "corrections": ("order_id", "line_no"),
}
TYPED_RULES = ("int", "decimal", "date", "datetime")  # CSV columns whose text also has a typed meaning


def _columns_compared(v):
    """Raw columns, plus '<col>__typed' for CSV text columns that have a typed meaning."""
    cols = [c for c, _ in v.columns]
    if v.fmt == "csv":
        cols += [f"{c}__typed" for c, rule, _ in v.value_rules if rule in TYPED_RULES]
    return cols


def _spark_values(spark, v, path):
    """Rows as tuples, decoded by Spark. Representation rules (applied identically on both sides):
    timestamps -> UTC text with microseconds; CSV typed columns -> Spark's own parse (try_cast etc.)."""
    from pyspark.sql import functions as F

    df = read_raw(spark, v.name, [path])
    sel = []
    for c, t in v.columns:
        col = F.col(c)
        sel.append(F.date_format(col, TS_FMT_SPARK).alias(c) if t.startswith("timestamp") else col)
    if v.fmt == "csv":
        for c, rule, arg in v.value_rules:
            if rule == "int":
                e = F.expr(f"try_cast({c} as int)")
            elif rule == "decimal":
                e = F.expr(f"try_cast({c} as decimal({arg[0]},{arg[1]}))")
            elif rule == "date":
                e = F.to_date(F.expr(f"try_to_timestamp({c}, 'yyyy-MM-dd')"))
            elif rule == "datetime":
                e = F.date_format(F.expr(f"try_to_timestamp({c}, 'yyyy-MM-dd HH:mm')"), TS_FMT_SPARK)
            else:
                continue
            sel.append(e.alias(f"{c}__typed"))
    return [tuple(r) for r in df.select(*sel).collect()]


def _reference_values(v, path):
    """Rows as tuples, read WITHOUT Spark, with the same representation rules."""
    import pyarrow.parquet as pq

    def ts(x):
        """Format a timestamp as UTC text so both readers compare alike."""
        if x is None:
            return None
        if x.tzinfo is not None:
            x = x.astimezone(dt.UTC).replace(tzinfo=None)
        return x.strftime(TS_FMT_PY)

    if v.fmt == "parquet":
        t = pq.ParquetFile(path).read()  # the file alone: no folder-name columns
        cols = [
            [ts(x) for x in t.column(c).to_pylist()] if typ.startswith("timestamp") else t.column(c).to_pylist()
            for c, typ in v.columns
        ]
        return list(zip(*cols))

    def typed(rule, arg, s):  # Python's reading of the text; None = unparseable
        """Python's own reading of a CSV value; None means unparseable."""
        if s is None:
            return None
        try:
            if rule == "int":
                return int(s)
            if rule == "decimal":
                return Decimal(s).quantize(Decimal(1).scaleb(-arg[1]))
            if rule == "date":
                return dt.datetime.strptime(s, "%Y-%m-%d").date()
            if rule == "datetime":
                return dt.datetime.strptime(s, "%Y-%m-%d %H:%M").strftime(TS_FMT_PY)
        except (ValueError, InvalidOperation):
            return None

    with open(path, newline="", encoding="utf-8") as fh:
        recs = list(csv.DictReader(fh))
    out = []
    for r in recs:
        raw = {c: (r[c] if r[c] != "" else None) for c, _ in v.columns}  # Spark reads an empty CSV field as null
        row = [raw[c] for c, _ in v.columns]
        row += [typed(rule, arg, raw[c]) for c, rule, arg in v.value_rules if rule in TYPED_RULES]
        out.append(tuple(row))
    return out


def compare_values(spark, v, spark_path, ref_path):
    """Compare every value. Returns (rows_spark, rows_ref, differences) where differences is a sorted list
    of (row key, column, spark value, reference value). Rows are matched as a multiset, then paired by key."""
    cols = _columns_compared(v)
    s_rows, r_rows = _spark_values(spark, v, str(spark_path)), _reference_values(v, str(ref_path))
    only_s, only_r = Counter(s_rows) - Counter(r_rows), Counter(r_rows) - Counter(s_rows)
    kidx = [cols.index(k) for k in ROW_KEYS[v.name]]

    def key(row):
        """Key columns of a row, for matching the two readers."""
        return tuple(row[i] for i in kidx)

    by_key_r = {key(r): r for r in only_r.elements()}
    diffs = []
    for s in only_s.elements():
        r = by_key_r.pop(key(s), None)
        if r is None:
            diffs.append((key(s), "<row only in Spark>", s, None))
            continue
        diffs += [(key(s), c, a, b) for c, a, b in zip(cols, s, r) if a != b]
    diffs += [(k, "<row only in reference>", None, r) for k, r in by_key_r.items()]
    return len(s_rows), len(r_rows), sorted(diffs, key=str)


def _samples():
    """Pick one development file for each raw schema variant."""
    import pyarrow.parquet as pq

    root = config.dataset_root("dev")
    rels = sorted(os.path.relpath(os.path.join(d, f), root) for d, _, fs in os.walk(root) for f in fs)
    out = {}
    for v in schemas.VARIANTS:
        cands = [r for r in rels if re.match(v.location, r)]
        if v.fmt == "parquet":  # orders_v1/v2 share a location: pick a file whose footer matches this variant
            cands = [
                r for r in cands if {f.name: str(f.type) for f in pq.read_schema(root / r)} == schemas.arrow_columns(v)
            ]
        out[v.name] = root / cands[0]
    return out


def _header(spark):
    """Print the Spark, time zone and catalog settings used by a self-test."""
    print(
        f"Spark {spark.version}; session timezone {spark.conf.get('spark.sql.session.timeZone')}; "
        f"catalog {config.CATALOG} = {config.CATALOG_TYPE} at {config.WAREHOUSE}",
        flush=True,
    )
    print(
        "SHOW NAMESPACES IN lake ->",
        [r[0] for r in spark.sql(f"SHOW NAMESPACES IN {config.CATALOG}").collect()],
        flush=True,
    )


def _self_test():
    """Positive test: for one sample file per variant, every decoded value equals the independent read."""
    spark = get_spark("kk-spark-selftest")
    spark.sparkContext.setLogLevel("ERROR")
    _header(spark)
    ok = True
    samples = _samples()
    for v in schemas.VARIANTS:
        path = samples[v.name]
        ns, nr, diffs = compare_values(spark, v, path, path)
        cols = _columns_compared(v)
        good = ns == nr and not diffs
        ok &= good
        rel = os.path.relpath(path, config.dataset_root("dev"))
        print(
            f"  {'OK  ' if good else 'FAIL'} {v.name:20s} sample={rel} rows spark={ns:,} reference={nr:,} "
            f"columns={len(cols)} values compared={ns * len(cols):,} differences={len(diffs)}"
            + ("" if good else f" e.g. {diffs[:3]}"),
            flush=True,
        )
    spark.stop()
    print("SELF-TEST", "PASS" if ok else "FAIL", flush=True)
    sys.exit(0 if ok else 1)


def _self_test_negative():
    """Negative test: plant known discrepancies in COPIES under /tmp/kk_51_r2 (raw data only read), let Spark
    read the altered copy while the reference reads the original, and require that the comparison reports
    exactly the planted (row, column) differences: no more, no fewer. Also one timezone case."""
    import check_raw_schemas as gate  # jobs/ is on sys.path (see top of file)
    import pyarrow as pa
    import pyarrow.parquet as pq

    out = "/tmp/kk_51_r2"
    if os.path.exists(out):
        raise RuntimeError(f"{out} already exists; remove it first")
    os.makedirs(out)
    samples = _samples()
    spark = get_spark("kk-spark-selftest-negative")
    spark.sparkContext.setLogLevel("ERROR")
    _header(spark)
    results = []

    def copy_of(name):
        """Copy a sample file into the scratch folder so it can be altered safely."""
        dst = os.path.join(out, name + os.path.splitext(str(samples[name]))[1])
        if not os.path.realpath(dst).startswith(out + "/"):
            raise RuntimeError(f"refusing to write outside {out}: {dst}")
        shutil.copy2(samples[name], dst)
        return dst

    def set_values(path, changes):  # changes: {column: {row_index: new_value}}
        """Overwrite chosen cells in a copied Parquet file, keeping its schema."""
        t = pq.ParquetFile(path).read()
        for c, rows in changes.items():
            i = t.column_names.index(c)
            vals = t.column(i).to_pylist()
            for r, new in rows.items():
                vals[r] = new
            t = t.set_column(i, t.schema.field(i), pa.array(vals, type=t.schema.field(i).type))
        pq.write_table(t, path)

    def check(case, v, spark_path, ref_path, expected, describe):
        """Run one planted-difference case and record whether exactly those differences were found."""
        accepted = (
            gate.check_parquet(spark_path, [v])[2] if v.fmt == "parquet" else gate.check_csv(spark_path, v)[1]
        ) is None
        ns, nr, diffs = compare_values(spark, v, spark_path, ref_path)
        found = {(k, c) for k, c, _, _ in diffs}
        passed = found == expected
        results.append(passed)
        print(f"\n== {case}: {describe}", flush=True)
        print(
            f"   gate format check on the altered copy: {'accepted (same columns and types)' if accepted else 'rejected'}",
            flush=True,
        )
        print(
            f"   rows spark={ns:,} reference={nr:,}; differences reported={len(diffs)}; planted={len(expected)}",
            flush=True,
        )
        for k, c, a, b in diffs[:6]:
            print(f"     key={k} column={c}: spark={a!r} reference={b!r}", flush=True)
        if len(diffs) > 6:
            print(f"     ... {len(diffs) - 6} more", flush=True)
        verdict = (
            "CAUGHT exactly the planted differences"
            if passed
            else f"NOT AS EXPECTED: missed {sorted(expected - found, key=str)} extra {sorted(found - expected, key=str)}"
        )
        print(f"   {verdict}", flush=True)

    try:
        # N1 orders v2: decimal +0.01, timestamp +1 microsecond, one character of customer_id
        v = schemas.BY_NAME["orders_v2"]
        orig = pq.ParquetFile(samples[v.name]).read().to_pylist()
        p = copy_of(v.name)
        set_values(
            p,
            {
                "unit_price_ghs": {0: orig[0]["unit_price_ghs"] + Decimal("0.01")},
                "order_ts": {1: orig[1]["order_ts"] + dt.timedelta(microseconds=1)},
                "customer_id": {2: orig[2]["customer_id"][:-1] + ("0" if orig[2]["customer_id"][-1] != "0" else "1")},
            },
        )

        def k(r):
            """Identity (order_id, line_no) of sample row r."""
            return orig[r]["order_id"], orig[r]["line_no"]

        check(
            "N1 orders_v2",
            v,
            p,
            samples[v.name],
            {(k(0), "unit_price_ghs"), (k(1), "order_ts"), (k(2), "customer_id")},
            "row 0 unit_price_ghs +0.01; row 1 order_ts +1 microsecond; row 2 last digit of customer_id changed",
        )

        # N2 legacy clickstream: price_ghs moved by the smallest possible double step (1 ULP)
        v = schemas.BY_NAME["clickstream_legacy"]
        orig = pq.ParquetFile(samples[v.name]).read().select(["event_id", "price_ghs"]).to_pylist()
        r0 = next(i for i, r in enumerate(orig) if r["price_ghs"] is not None)
        p = copy_of(v.name)
        set_values(p, {"price_ghs": {r0: math.nextafter(orig[r0]["price_ghs"], math.inf)}})
        check(
            "N2 clickstream_legacy",
            v,
            p,
            samples[v.name],
            {((orig[r0]["event_id"],), "price_ghs")},
            f"row {r0} price_ghs {orig[r0]['price_ghs']!r} -> next double up (1 ULP)",
        )

        # N3 corrections CSV: a genuine value change, and a representation-only change ("33.50" -> "33.5")
        v = schemas.BY_NAME["corrections"]
        src = str(samples[v.name])
        with open(src, newline="", encoding="utf-8") as fh:
            rows = list(csv.reader(fh))
        ci = rows[0].index("correct_discount_ghs")
        g = 1
        rep = next(
            i
            for i in range(2, len(rows))
            if rows[i][ci].endswith("0") and "." in rows[i][ci] and (rows[i][0], rows[i][1]) != (rows[g][0], rows[g][1])
        )
        before_g, before_rep = rows[g][ci], rows[rep][ci]
        rows[g][ci] = str(Decimal(rows[g][ci]) + Decimal("0.10"))
        rows[rep][ci] = rows[rep][ci].rstrip("0")
        p = os.path.join(out, "corrections.csv")
        with open(p, "w", newline="", encoding="utf-8") as fh:
            csv.writer(fh, lineterminator="\n").writerows(rows)
        kg, kr = (rows[g][0], rows[g][1]), (rows[rep][0], rows[rep][1])
        check(
            "N3 corrections",
            v,
            p,
            src,
            {(kg, "correct_discount_ghs"), (kg, "correct_discount_ghs__typed"), (kr, "correct_discount_ghs")},
            f"line {g + 1} {before_g!r} -> {rows[g][ci]!r} (genuine change: text AND typed value must differ); "
            f"line {rep + 1} {before_rep!r} -> {rows[rep][ci]!r} (representation only: text differs, typed value must NOT)",
        )

        # N4 timezone: the original new-clickstream sample decoded with a wrong session timezone
        v = schemas.BY_NAME["clickstream_new"]
        orig = pq.ParquetFile(samples[v.name]).read().select(["event_id", "event_ts"]).to_pylist()
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        try:
            check(
                "N4 clickstream_new",
                v,
                samples[v.name],
                samples[v.name],
                {((r["event_id"],), "event_ts") for r in orig if r["event_ts"] is not None},
                "original file (unaltered), but Spark session timezone set to America/New_York instead of UTC",
            )
        finally:
            spark.conf.set("spark.sql.session.timeZone", config.SESSION_TIMEZONE)
    finally:
        spark.stop()
        shutil.rmtree(out)
        print(f"\nremoved {out}: {not os.path.exists(out)}", flush=True)
    ok = all(results) and len(results) == 4
    print(
        "NEGATIVE SELF-TEST",
        "PASS (every planted discrepancy caught, nothing else reported)" if ok else "FAIL",
        flush=True,
    )
    sys.exit(0 if ok else 1)


if __name__ == "__main__" and "--self-test" in sys.argv:
    _self_test()
if __name__ == "__main__" and "--self-test-negative" in sys.argv:
    _self_test_negative()
