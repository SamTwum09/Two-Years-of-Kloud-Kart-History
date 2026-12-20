"""Kloud Kart Module 5A: the pipeline command. Stages: reference, orders (with Finance's corrections), events,
promotion performance, and single-month reprocessing. It WRITES lake.kk, so it runs only through the launcher:

    python /home/jovyan/work/jobs/launch.py /home/jovyan/work/jobs/pipeline.py --stage all --dataset history
    python /home/jovyan/work/jobs/launch.py /home/jovyan/work/jobs/pipeline.py --month 2025-12 --dataset history
    python /home/jovyan/work/jobs/launch.py /home/jovyan/work/jobs/pipeline.py --stage reference|orders|events|promotion_performance

The pinned environment (Spark 4.1.2, Iceberg 1.11.0) is defined by docker-compose.yml and spark-defaults.conf; set-up and
run order are in README.md and runtime_report.md ("How to reproduce").

Labels that remain in stored rule text and in messages (kept unchanged so that stored rows stay comparable across runs):
  item A     = the duplicate-event rule: earliest arrival, then lowest relative path, then lowest row index
  P6-1..P6-5 = the corrections rules (ADR-001): applied in every run that writes order_lines, by tag + one MERGE
  P7-1, C7-1 = the baseline rule (ADR-003): 4 nearest same-weekday ordinary days; a lift only with all 4
  C7-3       = revenue lift is not profit (no product cost data)
  Q10        = 12-13 July 2025 excluded from baselines (data_findings.md, "Looked wrong")
  P8-4       = after a month run, only the affected promotions are rewritten (ADR-002 C-2)

Run log (ADR-002; reconciliation in data_findings.md): every stage, after the gate and with Spark up,
back-fills final events for inactive earlier runs from the launcher's records, appends `started` to pipeline_runs,
does its work, reads its counts back from the committed snapshots, appends its equations to reconciliation_log and
only then appends `succeeded` (with the data tables' and reconciliation_log's snapshot IDs, never pipeline_runs' own).
A controlled stop with Spark up appends `failed`; anything else is back-filled by the next run.

Full rebuild (ADR-002): `--stage all` runs reference, orders, events in ONE launcher
run (one run_id, one lock hold, one gate, one Spark session); orders and events use the products table written
earlier in the same run; one reconciliation_log append with all nine equations; one `succeeded`. The single-stage
commands run the same writer functions and keep reading lake.kk.products.

Month reprocessing (ADR-002, section C-2): `--month YYYY-MM` replaces ONLY
month M (UTC) of events, order_line_exports and order_lines (overwrite by the month predicate the pipeline builds
itself; every written row must lie in M) and M's rejected rows; products and promotions are not rewritten. Before
Spark: the raw files are selected (legacy folders M and M+1; new folders M .. M + MONTH_LATE_MARGIN_DAYS), every other
clickstream file is shown by its footer statistics to hold no event of M (else stop), folder coverage is checked
against the manifest, and the gate runs on the selected files with a SHA-256 integrity check. Orders: all
exports are read and checked, M is written; the corrections whose line is in M are re-applied by tag + one MERGE
limited to M, and Finance's whole list is re-classified and written. promotion_performance: only the affected
promotions are rewritten (one MERGE on promo_code), after proving every other promotion recomputes identically. Equations are stored
with scope 'month:YYYY-MM'; pipeline_runs records mode 'month' and the month.

Promotion-performance stage (ADR-003): reads
promotions, events and order_lines at fixed snapshots (the run's own namespace in --stage all, else lake.kk); stops before
writing on overlapping promotions, a window that is not positive or crosses midnight, an unknown promotion code, or a
coded line outside its window or scope; builds one row per promotion with the funnel and sales in the window, the
baseline on the 4 nearest same-weekday ordinary days and the lift (only with 4 days); Q13/Q16/Q17 are working
assumptions stored as rule columns; no profit is computed (no cost data). Replaced in one commit with the input
snapshot IDs as snapshot properties; two equations and a money cross-check against the attributed order lines.
`--namespace probe` writes to lake.probe instead of lake.kk and exists for TESTS ONLY.

Orders stage (ADR-001; data_findings.md F-02, F-05, F-08): customer-ID format checked against
each export's date; read the 25 exports; normalise customer_id; app clock correction with boundary guards
(END guard hour: a line stamped there is placed by the export that holds it, else the run stops);
(--clock-correction on|off, default on); reject unparseable rows; stop on any copy conflict or backward status;
write `order_line_exports` (every copy) and `order_lines` (latest copy, uncorrected), one commit each.

Finance's corrections (ADR-001; data_findings.md F-09, F-10) are part of every orders run:
Finance's list is parsed, checked and matched to the lines BEFORE any write (applied / duplicate_identical /
unmatched; a conflicting duplicate or a discount below 0 or above gross stops with 11). After `order_lines` is written
uncorrected, that snapshot is tagged `pre_corrections_<run_id>`, then ONE `MERGE INTO order_lines` SETS discount_ghs,
net_ghs, is_corrected, corrected_on (= Finance's raised_on) and correction_reason (= Finance's reason) for the applied lines; discount_ghs_original is never
touched; order_line_exports is never corrected. Then `correction_list` (with match_status) and the source IN
('orders', 'corrections') rows of `rejected_rows` are written, one commit each. Read-back checks: row count unchanged,
corrected lines = applied rows, money moved = sum(correct - original), tag = the uncorrected snapshot, and the two
snapshots differ only in the four corrected columns.

Events stage (data_findings.md F-01, F-03, F-04, F-06): gate, then read both clickstream layouts from explicit file lists;
map event types, convert prices, read legacy times as UTC, add the catalogue category (lake.kk.products); reject
null-required / unconvertible rows; stop on conflicting duplicates; keep the earliest arrival of identical duplicates;
check raw = events + rejected; replace `events` (one commit) and the source='clickstream' rows of `rejected_rows`
(one commit). Every snapshot carries run_id; events also records the products snapshot and catalogue checksum.

Reference stage (data_findings.md; ADR-001):
 1. write self-check FIRST (no launcher -> exit 77 before anything else runs);
 2. raw-schema gate on the whole dataset: anything but PASS stops with the gate's code (10 / 20 / 3);
 3. build products and promotions from the raw files with built-in Spark functions only, and CHECK both before
    writing either (a failed check writes nothing, exit 11). correction_list is written by the orders stage;
 4. check every existing table's columns against kk/schemas.py CURATED (any difference stops the run with exit 12
    before ANY table is written), then replace each table in ONE commit tagged with the launcher's run_id
    (products also records the catalogue checksum).
Three commits, so a run killed between them leaves the tables at different runs: re-run (known limit, ADR-002).
"""

import argparse
import datetime as dt
import glob
import hashlib
import json
import os
import re
import sys
import time

import pyarrow.parquet as pq

# pyspark is imported inside the functions that use Spark, not here: plain `python` in the container has no pyspark
# (spark-submit provides it), and a direct run must still reach write_self_check() and stop with exit 77.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import check_raw_schemas  # noqa: E402
from kk import config, schemas  # noqa: E402
from kk.spark import (
    TableSchemaMismatch,
    append_rows,
    current_snapshot,  # noqa: E402
    ensure_table,
    get_spark,
    latest_snapshot,
    proc_info,
    read_raw,
    replace_table,
    write_self_check,
)

EXIT_GATE_FAIL = 10  # check_raw_schemas.py's FAIL code: missing/unlisted raw files, schema mismatch, no manifest


class StageStop(Exception):
    """A check failed: stop loudly, write nothing further."""

    def __init__(self, code, message):
        """Keep the exit code the job must end with, alongside the message."""
        super().__init__(message)
        self.code = code


def say(*parts):
    """Print one progress line, prefixed so the launcher log can be searched by job."""
    print("[pipeline]", *parts, flush=True)


def manifest_hash(dataset, rel):
    """SHA-256 recorded for a raw file in the dataset's manifest (None if there is no manifest)."""
    m = config.MANIFESTS.get(dataset)
    if not m or not m.exists():
        return None
    with open(m) as fh:
        for line in fh:
            h, _, path = line.strip().partition("  ")
            if path in (rel, f"./{rel}"):
                return h
    return None


def file_sha256(path):
    """SHA-256 of a file, read in 1 MiB blocks (the same digest as sha256sum)."""
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def first_rows(df, n=5):
    """Up to n rows as dicts, to show examples in a stop message."""
    return [r.asDict() for r in df.limit(n).collect()]


def require_none(df, what):
    """Stop if df has any rows; show up to 5 of them."""
    n = df.count()
    if n:
        raise StageStop(config.EXIT_DATA_CHECK, f"{what}: {n} row(s), e.g. {first_rows(df)}")


# ------------------------------------------------------------------ builders (built-in functions only)
def build_products(spark, root, run_id):
    """The products table from the raw catalogue: explicit schema, source file and run id added; stops on a null or
    duplicate product_id. Nothing is written here."""
    from pyspark.sql import functions as F

    rel = config.REFERENCE_FILES["products"]
    raw = read_raw(spark, "products", [os.path.join(root, rel)])
    df = raw.select(
        *[F.col(c) for c, _ in schemas.BY_NAME["products"].columns],
        F.lit(rel).alias("src_file"),
        F.lit(run_id).alias("_run_id"),
    )
    require_none(df.where(F.col("product_id").isNull()), "products: null product_id")
    require_none(df.groupBy("product_id").count().where("count > 1"), "products: duplicate product_id")
    return df


def build_promotions(spark, root, run_id, products):
    """The promotions table from the raw calendar: local times parsed with the declared format and converted to UTC,
    every value checked (Spark must parse what the gate accepted). Nothing is written here."""
    from pyspark.sql import functions as F

    rel = config.REFERENCE_FILES["promotions"]
    raw = read_raw(spark, "promotions", [os.path.join(root, rel)])
    fmt, tz = config.PROMO_DATETIME_FORMAT, config.PROMO_TIMEZONE

    def local_to_utc(c):
        """Parse column c as text in the promotion calendar's format and convert it from its local time zone to UTC."""
        return F.to_utc_timestamp(F.expr(f"try_to_timestamp({c}, '{fmt}')"), tz)

    df = raw.select(
        F.col("promo_code"),
        F.col("promo_name"),
        F.col("category").alias("category_raw"),
        F.when(F.col("category") == "ALL", "all").otherwise("category").alias("scope"),
        F.when(F.col("category") == "ALL", F.lit(None).cast("string"))
        .otherwise(F.col("category"))
        .alias("scope_category"),
        F.expr("try_cast(hero_product_id AS int)").alias("hero_product_id"),
        F.expr("try_cast(discount_pct AS decimal(5,2))").alias("discount_pct"),
        F.col("starts_at_local"),
        F.col("ends_at_local"),
        local_to_utc("starts_at_local").alias("starts_at_utc"),
        local_to_utc("ends_at_local").alias("ends_at_utc"),
        F.lit(rel).alias("src_file"),
        F.lit(run_id).alias("_run_id"),
    )
    require_none(df.groupBy("promo_code").count().where("count > 1"), "promotions: duplicate promo_code")
    # the gate accepted every value (Python); Spark must parse every one too, or we stop
    for c in ("hero_product_id", "discount_pct", "starts_at_utc", "ends_at_utc"):
        require_none(df.where(F.col(c).isNull()), f"promotions: Spark could not parse {c}")
    require_none(
        df.where(F.col("ends_at_utc") <= F.col("starts_at_utc")), "promotions: window ends at or before it starts"
    )
    require_none(
        df.join(products.select(F.col("product_id").alias("hero_product_id")), "hero_product_id", "left_anti"),
        "promotions: hero_product_id not in products",
    )
    cats = products.select(F.col("category").alias("scope_category")).distinct()
    require_none(
        df.where(F.col("scope") == "category").join(cats, "scope_category", "left_anti"),
        "promotions: category that no product has",
    )
    return df


def build_correction_list(spark, root, run_id):
    """Finance's corrections list, parsed and checked (Spark must parse what the gate accepted). Matching to order
    lines happens later, in classify_corrections. Nothing is written here."""
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    rel = config.REFERENCE_FILES["correction_list"]
    raw = read_raw(spark, "corrections", [os.path.join(root, rel)])
    raw_cols = [c for c, _ in schemas.BY_NAME["corrections"].columns]
    # B: row identity = file + SHA-256 of the row's content + occurrence number (identical rows are interchangeable,
    # so numbering them within the same fingerprint is deterministic without relying on file order)
    fp = F.sha2(F.to_json(F.struct(*[F.col(c) for c in raw_cols])), 256)
    occ = F.row_number().over(Window.partitionBy("row_fingerprint").orderBy("row_fingerprint"))
    parsed = raw.select(
        F.col("order_id"),
        F.col("line_no").alias("line_no_raw"),
        F.expr("try_cast(line_no AS int)").alias("line_no"),
        F.col("correct_discount_ghs").alias("correct_discount_ghs_raw"),
        F.expr("try_cast(correct_discount_ghs AS decimal(12,2))").alias("correct_discount_ghs"),
        F.col("reason"),
        F.col("raised_on").alias("raised_on_raw"),
        F.to_date(F.expr("try_to_timestamp(raised_on, 'yyyy-MM-dd')")).alias("raised_on"),
        fp.alias("row_fingerprint"),
    )
    ok = F.col("line_no").isNotNull() & F.col("correct_discount_ghs").isNotNull() & F.col("raised_on").isNotNull()
    df = (
        parsed.withColumn("parse_status", F.when(ok, "ok").otherwise("unparseable"))
        .withColumn("occurrence", occ.cast("int"))
        .withColumn("duplicate_status", F.when(F.col("occurrence") == 1, "first").otherwise("duplicate_identical"))
        .withColumn(
            "match_status", F.lit(None).cast("string")
        )  # set by the Phase 6 corrections MERGE (applied / unmatched)
        .withColumn("src_file", F.lit(rel))
        .withColumn("_run_id", F.lit(run_id))
        .select(*[c for c, _ in schemas.CURATED["correction_list"]])
    )
    require_none(
        df.where(F.col("parse_status") != "ok"), "correction_list: Spark could not parse a value the gate accepted"
    )
    firsts = df.where(F.col("duplicate_status") == "first")
    require_none(
        firsts.groupBy("order_id", "line_no").count().where("count > 1"),
        "correction_list: conflicting duplicates (same order line, different values)",
    )
    return df


# ------------------------------------------------------------------ events
EVENT_TYPE_MAP = {"page_view": "view", "cart_add": "add_to_cart"}  # F-04; other values are already the same


def clickstream_files(root):
    """{variant name: [absolute paths]} for the two clickstream layouts, by the gate's own location rules."""
    out = {"clickstream_legacy": [], "clickstream_new": []}
    base = os.path.join(root, "clickstream")
    for d, _, fs in os.walk(base):
        for f in fs:
            rel = os.path.relpath(os.path.join(d, f), root).replace(os.sep, "/")
            for name in out:
                if re.match(schemas.BY_NAME[name].location, rel):
                    out[name].append(os.path.join(root, rel))
    return {k: sorted(v) for k, v in out.items()}


def build_events(spark, root, run_id, products, files=None, month=None):
    """Returns (events, rejected, stats). Raises StageStop(11) on a conflicting duplicate or an unknown event type.
    Explicit file lists + explicit schemas: no inference; folder names never become columns (checked by replace_table).
    Month mode: `files` = the month's file selection (month_selection) and only rows whose event_ts is in the month are kept
    (rows with no event_ts have no month and are left to the full run)."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    files = files or clickstream_files(root)
    layouts = []  # per layout: (raw rows, output columns, payload expression)
    for name, layout in (("clickstream_legacy", "legacy"), ("clickstream_new", "new")):
        if not files[name]:
            continue
        raw_cols = [c for c, _ in schemas.BY_NAME[name].columns]
        df = read_raw(spark, name, files[name]).select(
            "*", F.col("_metadata.file_path").alias("_path"), F.col("_metadata.row_index").alias("_row_index")
        )
        rel = F.regexp_extract("_path", r"(clickstream/.*)$", 1)
        if layout == "legacy":
            arrival = F.make_date(
                F.regexp_extract("_path", r"year=(\d{4})", 1).cast("int"),
                F.regexp_extract("_path", r"month=(\d{2})", 1).cast("int"),
                F.lit(1),
            )
            dec = F.expr("try_cast(price_ghs AS decimal(12,2))")
            price_bad = F.col("price_ghs").isNotNull() & (dec.isNull() | (dec.cast("double") != F.col("price_ghs")))
            price, price_raw, unit = dec, F.expr("try_cast(price_ghs AS decimal(14,2))"), F.lit("GHS")
            ts, app = (
                F.col("event_ts").cast("timestamp"),
                F.lit(None).cast("string"),
            )  # wall clock read as UTC (P7, F-06)
        else:
            arrival = F.to_date(F.regexp_extract("_path", r"ingest_date=(\d{4}-\d{2}-\d{2})", 1))
            price = F.expr(
                "try_cast(try_cast(price_pesewas AS decimal(14,0)) / 100 AS decimal(12,2))"
            )  # exact; overflow -> null
            price_bad = F.col("price_pesewas").isNotNull() & price.isNull()
            price_raw, unit = F.expr("try_cast(price_pesewas AS decimal(14,2))"), F.lit("pesewas")
            ts, app = F.col("event_ts"), F.col("app_version")
        mapped = F.coalesce(
            F.element_at(F.create_map(*[F.lit(x) for kv in EVENT_TYPE_MAP.items() for x in kv]), F.col("event_type")),
            F.col("event_type"),
        )
        cols = [
            "event_id",
            "session_id",
            "customer_id",
            "product_id",
            mapped.alias("event_type"),
            F.col("event_type").alias("event_type_raw"),
            ts.alias("event_ts"),
            price.alias("price_ghs"),
            price_raw.alias("price_raw"),
            unit.alias("price_raw_unit"),
            "device",
            "city",
            "referrer",
            "order_id",
            app.alias("app_version"),
            F.lit(layout).alias("source_layout"),
            rel.alias("src_file"),
            F.col("_row_index").alias("src_row_index"),
            arrival.alias("arrival_date"),
            price_bad.alias("price_bad"),
        ]
        payload = F.to_json(F.struct(*[F.col(c) for c in raw_cols])).alias("raw_payload")
        layouts.append((df, cols, payload))
    parts = [d.select(*c, p) for d, c, p in layouts]  # full rows, exactly as before
    u = parts[0]
    for p in parts[1:]:
        u = u.unionByName(p)
    if month:
        u = u.where(month_filter("event_ts", month))
    # The raw union is NOT cached: at full scale it held ~17.7 GB (108 M rows with their JSON raw_payload) against a
    # 2.2 GB memory store, and the run died of heap exhaustion (runtime_report.md, tuning Exp. 1). Each action re-reads
    # the Parquet files instead; results are unchanged (same deterministic plan). content_hash is computed only for
    # duplicate candidates (below).
    stats = {"raw_rows": u.count(), "raw_by_layout": {r[0]: r[1] for r in u.groupBy("source_layout").count().collect()}}

    allowed = set(schemas.NEW_EVENT_TYPES)
    require_none(
        u.where(F.col("event_type").isNotNull() & ~F.col("event_type").isin(*allowed)),
        "events: unknown event_type (not in the mapped vocabulary)",
    )
    reason = F.when(
        F.col("event_id").isNull() | F.col("event_ts").isNull() | F.col("event_type").isNull(), "null_required_field"
    ).when(F.col("price_bad"), "price_unconvertible")
    u = u.withColumn("row_reason", reason)
    valid = u.where(F.col("row_reason").isNull())
    # Find the duplicate event_ids first with a light hash aggregation (only event_id and the basic-check columns are
    # read: no JSON, no hash, no sort), then give only the candidate groups the JSON payload, the content hash, the
    # ranking window and the conflict check. A single row always has rank 1 and one content variant, so winners,
    # conflicts, rejects and payloads are the same as ranking every row (runtime_report.md, tuning Exp. 5).
    dupkeys = (
        valid.groupBy("event_id")
        .agg(F.count(F.lit(1)).alias("_n"))
        .where("_n > 1")
        .select("event_id")
        .persist(StorageLevel.DISK_ONLY)
    )
    # Reduce each layout's RAW rows to the candidate keys BEFORE its JSON column exists (Spark does not push the
    # semi-join below that projection by itself); then the same month filter and basic checks as `valid`. Same payload expression, same rows -> byte-identical raw_payload.
    cparts = [d.join(F.broadcast(dupkeys), "event_id", "left_semi").select(*c, p) for d, c, p in layouts]
    cu = cparts[0]
    for p in cparts[1:]:
        cu = cu.unionByName(p)
    if month:
        cu = cu.where(month_filter("event_ts", month))
    cand = (
        cu.withColumn("row_reason", reason)
        .where(F.col("row_reason").isNull())
        .withColumn("content_hash", F.sha2(F.col("raw_payload"), 256))
    )
    # keep the earliest arrival; tie-break lowest relative path, then lowest row index (deterministic)
    w = Window.partitionBy("event_id").orderBy("arrival_date", "src_file", "src_row_index")
    ranked = cand.withColumn("_rn", F.row_number().over(w)).persist(StorageLevel.DISK_ONLY)
    # conflicting duplicates: same event_id, different raw content -> stop, never guess
    require_none(
        ranked.groupBy("event_id").agg(F.countDistinct("content_hash").alias("variants")).where("variants > 1"),
        "events: conflicting duplicates (same event_id, different content)",
    )
    singles = valid.join(F.broadcast(dupkeys), "event_id", "left_anti").drop("raw_payload")
    kept = singles.unionByName(ranked.where("_rn = 1").drop("_rn", "content_hash", "raw_payload"))
    dups = ranked.where("_rn > 1")

    cat = products.select("product_id", "category")
    events = (
        kept.join(F.broadcast(cat), "product_id", "left")
        .withColumn("_run_id", F.lit(run_id))
        .select(*[c for c, _ in schemas.CURATED["events"]])
    )

    # EXPECTED event counts from a light pass (product_id and the basic-check columns only), so write_events need not
    # materialise and cache 107 M events just to count them.
    # events = (valid - identical duplicates) joined to the catalogue, so each count is valid's minus the duplicates'.
    # These are expectations only: write_events compares them with the read-back of the written snapshot.
    def tally(df):
        """Count rows of df, and how many match no product or no category in the catalogue."""
        r = (
            df.select("product_id")
            .join(F.broadcast(cat), "product_id", "left")
            .agg(
                F.count(F.lit(1)).alias("n"),
                F.count_if(F.col("product_id").isNull()).alias("no_pid"),
                F.count_if(F.col("category").isNull()).alias("no_cat"),
            )
            .collect()[0]
        )
        return r.n, r.no_pid, r.no_cat

    (vn, vp, vc), (dn, dp, dc) = tally(valid), tally(dups)
    stats.update(expected_events=vn - dn, expected_without_product_id=vp - dp, expected_without_category=vc - dc)

    def rejects(df, reason_col, disposition):
        """Shape rows of df as rejected_rows records with the given reason and disposition."""
        return df.select(
            F.lit(run_id).alias("run_id"),
            F.lit("clickstream").alias("source"),
            "src_file",
            "src_row_index",
            F.col("event_id").alias("business_key"),
            F.date_format("event_ts", "yyyy-MM").alias("period_month"),
            reason_col.alias("reason_code"),
            F.lit(disposition).alias("disposition"),
            "raw_payload",
        )

    rejected = rejects(dups, F.lit("duplicate_event_identical"), "removed_duplicate").unionByName(
        rejects(u.where(F.col("row_reason").isNotNull()), F.col("row_reason"), "quarantined")
    )
    return events, rejected, stats


def write_partial(spark, table, df, declared, run_id, where_sql):
    """Replace only the rows matching where_sql (e.g. source = 'clickstream') in ONE commit tagged with the run."""
    from pyspark.sql import functions as F

    ensure_table(spark, table, declared)
    if [(f.name, f.dataType.simpleString()) for f in df.schema.fields] != list(declared):
        raise TableSchemaMismatch(f"{table}: the built data differs from the declared columns")
    df.writeTo(table).option("snapshot-property.run_id", run_id).overwrite(F.expr(where_sql))
    return latest_snapshot(spark, table)


REJECTED_PARTITION = ["source", "period_month"]


def ensure_rejected_rows(spark, table):
    """rejected_rows layout (2026-12-16, ADR-002 C-3): partitioned by identity(source), identity(period_month), so every
    replacement filter used by write_partial (source, or source + period_month) covers whole files, and compaction, which
    never mixes partitions, can't put rows of different sources or months into one file. Before this the table was
    unpartitioned; its files were single-month only by accident, and compacting them into one file broke every month
    run and the full rebuild. Stops (TableSchemaMismatch) before any write if the layout or a file isn't right; an
    existing unpartitioned table must be migrated first."""
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {table} ({schemas.curated_ddl('rejected_rows')}) USING iceberg PARTITIONED BY (source, period_month)"
    )
    ensure_table(spark, table, schemas.CURATED["rejected_rows"])
    # the CURRENT spec from Iceberg itself: DESCRIBE lists identity partitions differently from transforms (no "Part N" rows)
    cur = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table).spec()
    spec = [f.name() for f in cur.fields() if str(f.transform()) == "identity"]
    if spec != REJECTED_PARTITION or len(cur.fields()) != len(spec):
        raise TableSchemaMismatch(
            f"{table}: partition fields {spec}, expected {REJECTED_PARTITION}: migrate the table first"
        )
    old = spark.sql(f"SELECT count(*) FROM {table}.files WHERE partition.source IS NULL").collect()[0][0]
    if old:
        raise TableSchemaMismatch(
            f"{table}: {old} data file(s) still in the old unpartitioned layout: the migration is incomplete"
        )


# ------------------------------------------------------------------ month reprocessing (ADR-002, section C-2)
def month_window(month):
    """'YYYY-MM' -> (first day, first day of the next month) as dates. The predicate is always built here."""
    y, m = int(month[:4]), int(month[5:7])
    return dt.date(y, m, 1), dt.date(y + (m == 12), m % 12 + 1, 1)


def month_filter(col, month):
    """Column predicate [first instant of the month, first instant of the next month) in UTC."""
    from pyspark.sql import functions as F

    a, b = month_window(month)
    return (F.col(col) >= F.lit(f"{a} 00:00:00").cast("timestamp")) & (
        F.col(col) < F.lit(f"{b} 00:00:00").cast("timestamp")
    )


def month_sql(col, month):
    """SQL predicate: col lies in the calendar month (UTC), as a half-open range [first day, first day of next month)."""
    a, b = month_window(month)
    return f"{col} >= TIMESTAMP '{a} 00:00:00' AND {col} < TIMESTAMP '{b} 00:00:00'"


def replace_month(spark, table, df, declared, run_id, col, month, props=None):
    """Replace exactly one month of a month-partitioned table in ONE commit: every built row must lie in
    the month (else stop, nothing written), then writeTo().overwrite(<month predicate>), which also empties a month
    whose new result is empty (Iceberg capability probe, probe_iceberg_output.txt test 2b). Returns the snapshot id."""
    from pyspark.sql import functions as F

    ensure_table(spark, table, declared)
    if [(f.name, f.dataType.simpleString()) for f in df.schema.fields] != list(declared):
        raise TableSchemaMismatch(f"{table}: the built data differs from the declared columns")
    outside = df.where(~month_filter(col, month) | F.col(col).isNull()).count()
    if outside:
        raise StageStop(
            config.EXIT_DATA_CHECK, f"{table}: {outside} built row(s) fall outside {month}: nothing written"
        )
    w = df.writeTo(table).option("snapshot-property.run_id", run_id).option("snapshot-property.kk.month", month)
    for k, v in (props or {}).items():
        w = w.option(f"snapshot-property.{k}", str(v))
    w.overwrite(F.expr(month_sql(col, month)))
    return latest_snapshot(spark, table)


def month_count(spark, table, snap, col, month):
    """Rows of one month in a given snapshot of a table."""
    return spark.sql(f"SELECT count(*) FROM {table} VERSION AS OF {snap} WHERE {month_sql(col, month)}").collect()[0][0]


def month_selection(root, dataset, month):
    """Before Spark: the raw files month M reads, and the guards around them.
    - legacy `year=/month=` folders M and M+1 (they are arrival months: M+1 holds M's last days);
    - new `ingest_date=` folders from the 1st of M to the last day of M + MONTH_LATE_MARGIN_DAYS;
    - every OTHER clickstream file: its footer min/max event_ts must not overlap M (events of M outside the expected
      folders stop the run; they are never silently left out);
    - coverage: every manifest-listed file of the selected folders is present and selected;
    - all order exports (small; a line's copies are matched across exports) and the three reference files.
    Raises StageStop(11) on a guard, (10) on missing or unlisted files."""
    a, b = month_window(month)
    last_new = b - dt.timedelta(days=1) + dt.timedelta(days=config.MONTH_LATE_MARGIN_DAYS)
    legacy_ok = {f"{a:%Y-%m}", f"{b:%Y-%m}"}
    files = clickstream_files(root)

    def rel(p):
        """Path of p relative to the dataset root, with forward slashes."""
        return os.path.relpath(p, root).replace(os.sep, "/")

    def legacy_ym(p):
        """'YYYY-MM' taken from an old-layout file path (year=/month=)."""
        m = re.search(r"year=(\d{4})/month=(\d{2})", p)
        return f"{m.group(1)}-{m.group(2)}"

    def ingest(p):
        """Ingest date taken from a new-layout file path."""
        return dt.date.fromisoformat(re.search(r"ingest_date=(\d{4}-\d{2}-\d{2})", p).group(1))

    sel_legacy = [p for p in files["clickstream_legacy"] if legacy_ym(p) in legacy_ok]
    sel_new = [p for p in files["clickstream_new"] if a <= ingest(p) <= last_new]
    chosen = set(sel_legacy) | set(sel_new)
    lo, hi = dt.datetime(a.year, a.month, a.day), dt.datetime(b.year, b.month, b.day)
    overlap = []
    for p in files["clickstream_legacy"] + files["clickstream_new"]:
        if p in chosen:
            continue
        md = pq.ParquetFile(p).metadata
        i = md.schema.to_arrow_schema().get_field_index("event_ts")
        for g in range(md.num_row_groups):
            st = md.row_group(g).column(i).statistics
            if st is None or not st.has_min_max:
                raise StageStop(
                    config.EXIT_DATA_CHECK,
                    f"month {month}: {rel(p)} has no event_ts statistics, so it cannot "
                    f"be shown to hold no event of {month}: stop",
                )
            mn, mx = (
                v.replace(tzinfo=None) if v.tzinfo is None else v.astimezone(dt.UTC).replace(tzinfo=None)
                for v in (st.min, st.max)
            )
            if mn < hi and mx >= lo:
                overlap.append((rel(p), str(mn), str(mx)))
                break
    if overlap:
        raise StageStop(
            config.EXIT_DATA_CHECK,
            f"month {month}: {len(overlap)} clickstream file(s) outside the read window "
            f"(legacy {sorted(legacy_ok)}, new {a}..{last_new}) may hold events of {month}; nothing read or "
            f"written. e.g. {overlap[:5]}",
        )
    orders = order_files(root)
    data_months = sorted(
        {legacy_ym(p) for p in files["clickstream_legacy"]}
        | {f"{ingest(p):%Y-%m}" for p in files["clickstream_new"]}
        | {f"{(dt.date.fromisoformat(ed).replace(day=1) - dt.timedelta(days=1)):%Y-%m}" for ed, _, _ in orders}
    )
    if not data_months or not (data_months[0] <= month <= data_months[-1]):
        raise StageStop(
            config.EXIT_DATA_CHECK,
            f"month {month} is outside the data ({data_months[:1]}..{data_months[-1:]}): nothing to reprocess",
        )
    selected = sorted({rel(p) for p in chosen} | {rel(p) for _, _, p in orders} | set(config.REFERENCE_FILES.values()))
    listed = {}
    m = config.MANIFESTS.get(dataset)
    if m and m.exists():
        with open(m) as fh:
            for line in fh:
                if line.strip():
                    h, _, path = line.strip().partition("  ")
                    listed[path.removeprefix("./")] = h

        # Coverage from what SHOULD be there, not from what was found (otherwise a whole missing folder is never
        # checked): every manifest-listed file of the read window must be present and selected:
        # legacy folders M and M+1, new-layout dates in the window, every order export, the reference files.
        def expected(r):
            """Whether manifest entry r falls inside the window this run must read."""
            if not r.startswith("clickstream/"):
                return True
            if "year=" in r:
                return legacy_ym(r) in legacy_ok
            return a <= ingest(r) <= last_new

        not_selected = sorted(r for r in listed if expected(r) and r not in selected)
        unlisted = sorted(r for r in selected if r not in listed)
        if not_selected or unlisted:
            raise StageStop(
                EXIT_GATE_FAIL,
                f"month {month}: folder coverage differs from the manifest: listed but missing or not "
                f"selected {not_selected[:10]}; selected but not listed {unlisted[:10]}",
            )
    days = {ingest(p) for p in sel_new}
    first_new = min((ingest(p) for p in files["clickstream_new"]), default=None)
    no_folder = [
        str(a + dt.timedelta(days=k))
        for k in range((last_new - a).days + 1)
        if first_new
        and a + dt.timedelta(days=k) >= first_new
        and a + dt.timedelta(days=k) not in days
        and a + dt.timedelta(days=k) <= max(ingest(p) for p in files["clickstream_new"])
    ]
    return {
        "window": {
            "legacy_folders": sorted(legacy_ok),
            "new_from": str(a),
            "new_to": str(last_new),
            "margin_days": config.MONTH_LATE_MARGIN_DAYS,
        },
        "files": {"clickstream_legacy": sorted(sel_legacy), "clickstream_new": sorted(sel_new)},
        "selected_rels": selected,
        "manifest_hashes": listed,
        "counts": {
            "legacy": len(sel_legacy),
            "new": len(sel_new),
            "orders": len(orders),
            "reference": len(config.REFERENCE_FILES),
            "other_clickstream_checked_by_footer": len(files["clickstream_legacy"])
            + len(files["clickstream_new"])
            - len(chosen),
        },
        "days_without_new_folder": no_folder,
    }


def month_gate(dataset, root, run_id, month, sel):
    """The raw-schema gate on the selected files only, plus integrity (SHA-256 = manifest) of each selected file."""
    say(f"run {run_id}: month {month}: raw-schema gate on the {len(sel['selected_rels'])} selected files ...")
    if not sel["manifest_hashes"]:
        raise StageStop(
            EXIT_GATE_FAIL, f"month {month}: no manifest checksums for the selected files: nothing was read or written"
        )
    g = check_raw_schemas.run_gate(root, config.MANIFESTS.get(dataset), only=sel["selected_rels"])
    bad_hash = [r for r in sel["selected_rels"] if file_sha256(os.path.join(root, r)) != sel["manifest_hashes"].get(r)]
    say(
        f"gate {g['status']} (exit {g['exit_code']}): {g['files_found']} selected files, {len(g['failures'])} failures, "
        f"{len(g['value_problems'])} value problems; integrity: {len(bad_hash)} file(s) differ from the manifest"
    )
    if g["status"] != "PASS" or bad_hash:
        for f in g["failures"][:10]:
            say("  gate failure:", f)
        raise StageStop(
            g["exit_code"] or EXIT_GATE_FAIL,
            f"month gate {g['status']}; files differing from the manifest {bad_hash[:10]}: nothing was written",
        )
    return {
        "status": g["status"],
        "exit_code": g["exit_code"],
        "scope": "selected",
        "files": g["files_found"],
        "failures": len(g["failures"]),
        "value_problems": len(g["value_problems"]),
        "integrity_checked": len(sel["selected_rels"]),
    }


# ------------------------------------------------------------------ run log (ADR-002; rules K1 and K2)
TERMINAL_EVENTS = ("succeeded", "failed", "stopped", "abandoned")


def _now():
    """Current UTC time without tzinfo (the Spark session time zone is UTC)."""
    return dt.datetime.now(dt.UTC).replace(tzinfo=None)  # session time zone is UTC


def _ts(iso):
    """UTC time without tzinfo from an ISO string; None stays None."""
    return dt.datetime.fromisoformat(iso).astimezone(dt.UTC).replace(tzinfo=None) if iso else None


def _arg(args, flag, default):
    """Value following flag in the argument list, else default."""
    return args[args.index(flag) + 1] if flag in args and args.index(flag) + 1 < len(args) else default


def launcher_alive(rec):
    """K2: alive = same boot, and the recorded launcher or job leader PID still has its recorded start time."""
    try:
        with open("/proc/sys/kernel/random/boot_id") as fh:
            boot = fh.read().strip()
    except OSError:
        return True  # can't tell: treat as active, never guess
    if rec.get("boot_id") != boot:
        return False
    for pid, start in (
        (rec.get("launcher_pid"), rec.get("launcher_start")),
        (rec.get("job_leader_pid"), rec.get("job_leader_start")),
    ):
        p = proc_info(pid) if pid else None
        if p and start is not None and p["start"] == start:
            return True
    return False


def classify_record(rec, job_events):
    """K2 classification of one INACTIVE launcher record -> (event, exit_code, outcome)."""
    state, code, outcome = rec.get("state"), rec.get("exit_code"), rec.get("outcome") or ""
    # runs ended by the operator stop (launch.py --stop)
    if rec.get("stopped_by_operator") and state == "finished" and rec.get("stop_result") == "session emptied":
        return "stopped", code, f"stopped by operator (launch.py --stop); launcher: {outcome}"
    if state == "stopped by operator":
        return "stopped", code, outcome or "stopped by operator (launch.py --stop)"
    if state == "finished":
        if outcome.startswith("stopped by signal"):
            return "stopped", code, outcome
        if code == 0:
            if "started" in job_events:
                return "failed", code, "finished without recording success (launcher outcome: succeeded)"
            return "succeeded", code, outcome
        return "failed", code, outcome
    if state == "running":
        return "abandoned", None, "launcher record still 'running' but neither launcher nor job leader is alive"
    raise StageStop(config.EXIT_DATA_CHECK, f"launcher record {rec.get('run_id')}: unknown state {state!r}")


class RunLog:
    """pipeline_runs events and reconciliation_log rows for ONE stage run. Only used inside a pipeline job, which
    holds the launcher's single-writer lock (so back-fill is idempotent: one writer, append-missing-only)."""

    def __init__(self, spark, namespace, run_id, stage, dataset, rules=None, records_dir=None, month=None):
        """Hold what every run-log row of this run repeats; writes nothing yet."""
        self.spark, self.ns, self.run_id, self.stage, self.dataset = spark, namespace, run_id, stage, dataset
        self.month = month  # mode = 'month' with the month, else 'full'
        self.rules = rules or {}
        self.records_dir = str(records_dir or config.LOG_DIR)
        self.t_runs = f"{config.CATALOG}.{namespace}.pipeline_runs"
        self.t_rec = f"{config.CATALOG}.{namespace}.reconciliation_log"
        self.is_started = False

    def _append(self, name, rows):
        """Append rows to one of the run-log tables, stamped with this run id."""
        df = self.spark.createDataFrame(rows, schema=schemas.curated_ddl(name))
        return append_rows(self.spark, f"{config.CATALOG}.{self.ns}.{name}", df, schemas.CURATED[name], self.run_id)

    def _event(
        self,
        event,
        written_by="job",
        run_id=None,
        event_at=None,
        exit_code=None,
        outcome=None,
        stage=None,
        dataset=None,
        gate=None,
        snapshot_ids=None,
        rules=None,
        manifest=None,
        month="own",
    ):
        """Build one pipeline_runs row; unspecified fields default to this run."""
        month = self.month if month == "own" else month
        return (
            run_id or self.run_id,
            event,
            event_at or _now(),
            written_by,
            stage or self.stage,
            "month" if month else "full",
            month,
            dataset or self.dataset,
            self.ns,
            exit_code,
            outcome,
            json.dumps(rules, sort_keys=True) if rules is not None else None,
            manifest,
            json.dumps(gate, sort_keys=True) if gate is not None else None,
            json.dumps(snapshot_ids, sort_keys=True) if snapshot_ids is not None else None,
        )

    def open(self, gate):
        """Check both log tables' schemas, back-fill, then append `started`."""
        self.spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {config.CATALOG}.{self.ns}")
        for name in ("pipeline_runs", "reconciliation_log"):
            ensure_table(self.spark, f"{config.CATALOG}.{self.ns}.{name}", schemas.CURATED[name])
        self.backfill()
        m = config.MANIFESTS.get(self.dataset)
        manifest = file_sha256(m) if m and m.exists() else None
        self._append("pipeline_runs", [self._event("started", gate=gate, rules=self.rules, manifest=manifest)])
        self.is_started = True
        say(f"run log: started recorded in {self.t_runs}")

    def backfill(self):
        """K2: terminal events for INACTIVE pipeline runs of this namespace that have none yet, in one commit."""
        existing = {}
        for r in self.spark.sql(f"SELECT run_id, event FROM {self.t_runs}").collect():
            existing.setdefault(r.run_id, set()).add(r.event)
        rows, active, skipped_done = [], [], 0
        for path in sorted(glob.glob(os.path.join(self.records_dir, "*.json"))):
            try:
                with open(path) as fh:
                    rec = json.load(fh)
                rid, args = rec["run_id"], list(rec.get("args", []))
            except (OSError, ValueError, KeyError, TypeError) as e:
                raise StageStop(config.EXIT_DATA_CHECK, f"unreadable launcher record {path}: {e}")
            if (
                os.path.basename(rec.get("job", "")) != "pipeline.py"
                or _arg(args, "--namespace", config.NAMESPACE) != self.ns
            ):
                continue
            if rid == self.run_id:
                continue
            ev = existing.get(rid, set())
            if ev & set(TERMINAL_EVENTS):
                skipped_done += 1
                continue
            if rec.get("state") != "finished" and launcher_alive(rec):
                active.append(rid)
                continue
            event, code, outcome = classify_record(rec, ev)
            m_arg = _arg(args, "--month", None)
            rows.append(
                self._event(
                    event,
                    "launcher_record",
                    rid,
                    _ts(rec.get("end_utc")) or _now(),
                    code,
                    outcome,
                    _arg(args, "--stage", None) or ("month" if m_arg else None),
                    _arg(args, "--dataset", "dev"),
                    month=m_arg,
                )
            )
        if active:
            say(f"run log: back-fill left ACTIVE run(s) alone (never guessed): {active}")
        if rows:
            snap = self._append("pipeline_runs", rows)
            say(f"run log: back-filled {[(r[0], r[1]) for r in rows]} (snapshot {snap})")
        else:
            say(f"run log: back-fill found nothing to add ({skipped_done} run(s) already final)")
        return rows, active

    def failed(self, code, message):
        """Best effort, for a controlled stop while Spark is alive and `started` was written."""
        if not self.is_started:
            return
        try:
            self._append("pipeline_runs", [self._event("failed", exit_code=code, outcome=str(message)[:2000])])
            say(f"run log: failed recorded (exit {code})")
        except Exception as e:  # noqa: BLE001 - recording must never hide the real stop
            say(f"run log: could not record failed ({e}); the next run back-fills it from the launcher record")

    def record_equations(self, equations, scope="full"):
        """equations: [(source, equation, left (stage, reason, rows), [right terms], [flagged terms])].
        Appends one row per term (read-back counts) in ONE commit. Returns (snapshot, all_balanced, summary)."""
        now, rows, ok, summary = _now(), [], True, []
        for source, eq, left, right, flagged in equations:
            bal = left[2] == sum(t[2] for t in right)
            ok &= bal
            summary.append(f"{eq}: {left[2]} = {' + '.join(str(t[2]) for t in right)} {'OK' if bal else 'UNBALANCED'}")
            for st, reason, n in [left, *right, *flagged]:
                rows.append((self.run_id, scope, source, eq, st, reason, int(n), bal, now))
        snap = self._append("reconciliation_log", rows)
        return snap, ok, summary

    def succeeded(self, snapshot_ids):
        """K1: snapshot_ids = the stage's data tables + this run's reconciliation_log append; never pipeline_runs."""
        self._append(
            "pipeline_runs", [self._event("succeeded", exit_code=0, outcome="succeeded", snapshot_ids=snapshot_ids)]
        )
        say(f"run log: succeeded recorded with snapshots {snapshot_ids}")


def datasets_after(events):
    """Datasets whose rows may be in the tables, from (dataset, event) pairs of full rebuilds in time order.

    A success replaces every table, so only its dataset remains. A rebuild that started and did not succeed may have
    replaced some tables and not others, so its dataset is added.
    """
    found = set()
    for dataset, event in events:
        if event == "succeeded":
            found = {dataset}
        else:
            found.add(dataset)
    return found


def datasets_in(spark, namespace):
    """Datasets whose rows may be in this namespace's tables; empty if no full rebuild was ever started there."""
    table = f"{config.CATALOG}.{namespace}.pipeline_runs"
    if not spark.catalog.tableExists(table):
        return set()
    rows = spark.sql(
        f"SELECT dataset, event FROM {table} WHERE stage = 'all' AND mode = 'full' "
        f"AND event IN ('started', 'succeeded') ORDER BY event_at"
    ).collect()
    return datasets_after((r.dataset, r.event) for r in rows)


def check_same_dataset(found, requested, namespace):
    """A month or single-stage run replaces part of a build, so the tables must hold only the dataset it reads."""
    if not found or found == {requested}:
        return
    if len(found) == 1:
        only = next(iter(found))
        why = f"was built from dataset {only!r}, not {requested!r}"
        advice = f"Use --dataset {only}, or rebuild everything with --stage all."
    else:
        why = f"may hold several datasets {sorted(found)} because a full rebuild did not succeed"
        advice = "Rebuild everything with --stage all."
    raise StageStop(config.EXIT_DATA_CHECK, f"lake.{namespace} {why}: no table was changed. {advice}")


def snap_total(spark, table, snap):
    """Row count of a committed snapshot, from its Iceberg summary (no data read)."""
    s = spark.sql(f"SELECT summary FROM {table}.snapshots WHERE snapshot_id = {snap}").collect()[0][0]
    return int(s["total-records"])


def snap_reasons(spark, table, snap, source, reasons, month=None):
    """rejected_rows at a committed snapshot: count per reason_code for one source (known reasons listed even at 0);
    month: only that period_month."""
    extra = f" AND period_month = '{month}'" if month else ""
    got = {
        r[0]: r[1]
        for r in spark.sql(
            f"SELECT reason_code, count(*) FROM {table} VERSION AS OF {snap} "
            f"WHERE source = '{source}'{extra} GROUP BY reason_code"
        ).collect()
    }
    return {**{k: 0 for k in reasons}, **got}


def finish_run(log, equations, planned, readback, snaps, scope="full"):
    """Store the equations from read-back counts, then stop (11) on any imbalance or planned/read-back difference;
    otherwise record `succeeded` (K1). scope = 'full' or 'month:YYYY-MM'."""
    s_rec, ok, summary = log.record_equations(equations, scope)
    say(f"reconciliation (read back from committed snapshots): {'; '.join(summary)}; snapshot {s_rec}")
    diff = {k: (planned[k], readback.get(k)) for k in planned if planned[k] != readback.get(k)}
    if diff or not ok:
        raise StageStop(
            config.EXIT_DATA_CHECK,
            f"read-back check failed: planned vs committed {diff}; "
            f"balanced {ok}. Data are committed; the run is NOT succeeded: re-run",
        )
    log.succeeded({**snaps, "reconciliation_log": s_rec})
    return s_rec


# ------------------------------------------------------------------ orders (ADR-001)
ORDER_COMPARE = (
    "customer_id",
    "product_id",
    "quantity",
    "unit_price_ghs",
    "discount_ghs",
    "promo_code",
    "order_ts",
    "channel",
    "city",
)  # a later copy may change only status and exported_at


def order_files(root):
    """[(export_date 'YYYY-MM-DD', variant name, absolute path)], format from the customer_id footer type.
    Stops before Spark reads any row if a file is dated in the format gap or has the wrong format for its date."""
    loc = schemas.BY_NAME["orders_v1"].location  # v1 and v2 share the location rule
    out, bad = [], []
    for d, _, fs in os.walk(os.path.join(root, "orders")):
        for f in fs:
            rel = os.path.relpath(os.path.join(d, f), root).replace(os.sep, "/")
            m = re.match(loc, rel)
            if not m:
                continue
            ed, ftype = m.group("export_date"), str(pq.read_schema(os.path.join(root, rel)).field("customer_id").type)
            if config.ORDERS_V1_LAST_EXPORT < ed < config.ORDERS_V2_FIRST_EXPORT:
                bad.append((rel, ftype, "dated in the gap between the number and text formats"))
            elif ftype == "int64" and ed > config.ORDERS_V1_LAST_EXPORT:
                bad.append((rel, ftype, f"number format dated after {config.ORDERS_V1_LAST_EXPORT}"))
            elif ftype == "string" and ed < config.ORDERS_V2_FIRST_EXPORT:
                bad.append((rel, ftype, f"text format dated before {config.ORDERS_V2_FIRST_EXPORT}"))
            out.append((ed, "orders_v1" if ftype == "int64" else "orders_v2", os.path.join(root, rel)))
    if bad:
        raise StageStop(config.EXIT_DATA_CHECK, f"orders: customer_id format does not fit the export date: {bad}")
    return sorted(out)


def end_guard_tiebreak(g):
    """App lines stamped inside the END guard hour [END, END+1h) of the clock-correction window. Per order line, the set of
    exports holding its guard-hour copies decides: only CLOCK_END_GUARD_EXPORT_BEFORE (covers April) -> corrected;
    only CLOCK_END_GUARD_EXPORT_AFTER (covers May) -> left as recorded; anything else (both, or another export) stops the
    run. Returns (keys 'order_id#line_no' to correct, counts for the run record)."""
    from pyspark.sql import functions as F

    before, after = config.CLOCK_END_GUARD_EXPORT_BEFORE, config.CLOCK_END_GUARD_EXPORT_AFTER
    per_line = (
        g.groupBy("order_id", "line_no")
        .agg(F.array_sort(F.collect_set(F.date_format("export_date", "yyyy-MM-dd"))).alias("exports"))
        .cache()
    )
    one = F.size("exports") == 1
    both = F.array_contains("exports", before) & F.array_contains("exports", after)
    bad = per_line.where(~(one & F.col("exports")[0].isin(before, after)))
    n_both, n_other = bad.where(both).count(), bad.where(~both).count()
    if n_both or n_other:
        raise StageStop(
            config.EXIT_DATA_CHECK,
            f"orders: END guard hour [{config.CLOCK_WINDOW_END}, +{config.CLOCK_GUARD_HOURS}h): "
            f"{n_both} app line(s) in BOTH exports {before} and {after}, {n_other} in another export; the "
            f"export tie-breaker cannot place them, e.g. {first_rows(bad, 10)}",
        )
    keys = [f"{r.order_id}#{r.line_no}" for r in per_line.where(F.col("exports")[0] == before).collect()]
    counts = {
        "lines": per_line.count(),
        "copies": g.count(),
        "corrected_export_" + before: len(keys),
        "kept_export_" + after: per_line.where(F.col("exports")[0] == after).count(),
    }
    say(
        f"orders: END guard hour [{config.CLOCK_WINDOW_END}, +{config.CLOCK_GUARD_HOURS}h) export tie-breaker: {counts}"
    )
    return keys, counts


def build_orders(spark, root, run_id, products, clock="on", month=None):
    """Returns (exports, lines, rejected, stats). Raises StageStop(11) on any failed data check (export format, clock guard hours, copy conflicts, status changes, amounts).
    Lines are built uncorrected; Finance's corrections are applied after the write (apply_corrections).
    The raw exports are read ONCE: the typed columns (not the JSON payload) are kept on disk, every check is
    counted from them in as few passes as possible, and a failed check re-runs its own query to show examples."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    files = order_files(root)
    layouts = []  # per format: (raw rows, typed columns, payload expression)
    for name in ("orders_v1", "orders_v2"):
        paths = [p for _, n, p in files if n == name]
        if not paths:
            continue
        raw_cols = [c for c, _ in schemas.BY_NAME[name].columns]
        df = read_raw(spark, name, paths).select(
            "*", F.col("_metadata.file_path").alias("_path"), F.col("_metadata.row_index").alias("_row_index")
        )
        if name == "orders_v1":
            cid_raw, cid = F.col("customer_id").cast("string"), F.col("customer_id")
        else:
            cid_raw = F.col("customer_id")
            cid = F.when(
                F.col("customer_id").rlike(r"^C[0-9]+$"), F.expr("try_cast(substring(customer_id, 2) AS bigint)")
            )
        cols = [
            "order_id",
            "line_no",
            F.to_date(F.regexp_extract("_path", r"export_date=(\d{4}-\d{2}-\d{2})", 1)).alias("export_date"),
            F.col("exported_at").cast("timestamp").alias("exported_at"),
            cid_raw.alias("customer_id_raw"),
            cid.alias("customer_id"),
            "product_id",
            "quantity",
            "unit_price_ghs",
            "discount_ghs",
            "promo_code",
            "channel",
            "city",
            "status",
            F.col("order_ts").cast("timestamp").alias("order_ts"),
            F.regexp_extract("_path", r"(orders/.*)$", 1).alias("src_file"),
            F.col("_row_index").alias("src_row_index"),
        ]
        payload = F.to_json(F.struct(*[F.col(c) for c in raw_cols])).alias("raw_payload")
        layouts.append((df, cols, payload))

    def union(frames):
        """Union the frames by column name."""
        out = frames[0]
        for f in frames[1:]:
            out = out.unionByName(f)
        return out

    # app clock correction (data_findings.md F-08); recorded order_ts is the wall clock read as UTC
    start, end = F.lit(config.CLOCK_WINDOW_START).cast("timestamp"), F.lit(config.CLOCK_WINDOW_END).cast("timestamp")
    guard = F.expr(f"INTERVAL {config.CLOCK_GUARD_HOURS} HOURS")
    app = F.col("channel") == "app"
    in_start_guard = app & (F.col("order_ts") >= start) & (F.col("order_ts") < start + guard)

    u = union([d.select(*c) for d, c, _ in layouts]).persist(StorageLevel.DISK_ONLY)
    first = u.agg(F.count(F.lit(1)).alias("n"), F.count_if(in_start_guard).alias("start_guard")).collect()[0]
    stats = {"raw_rows": first.n, "files": len(files)}

    tie_keys = []
    if clock == "on":
        if first.start_guard:
            raise StageStop(
                config.EXIT_DATA_CHECK,
                f"orders: {first.start_guard} app line(s) inside the clock window's START guard hour, "
                f"e.g. {first_rows(u.where(in_start_guard).select('order_id', 'line_no', 'order_ts', 'src_file'), 10)}",
            )
        in_end_guard = app & (F.col("order_ts") >= end) & (F.col("order_ts") < end + guard)
        tie_keys, stats["clock_end_guard"] = end_guard_tiebreak(u.where(in_end_guard))

    def add_columns(df):
        """Apply the clock correction and add the derived columns and the reject reason."""
        if clock == "on":
            key = F.concat_ws("#", F.col("order_id"), F.col("line_no").cast("string"))
            corrected = (app & (F.col("order_ts") >= start) & (F.col("order_ts") < end)) | (
                app & (F.col("order_ts") >= end) & (F.col("order_ts") < end + guard) & key.isin(tie_keys)
            )
        else:
            corrected = F.lit(False)
        reason = F.when(
            F.col("order_id").isNull() | F.col("line_no").isNull() | F.col("order_ts").isNull(), "null_required_field"
        ).when(F.col("customer_id").isNull(), "customer_id_unparseable")
        return (
            df.withColumn("clock_corrected", F.coalesce(corrected, F.lit(False)))
            .withColumn(
                "order_ts_utc",
                F.when(
                    F.col("clock_corrected"), F.col("order_ts") - F.expr(f"INTERVAL {config.CLOCK_SHIFT_HOURS} HOURS")
                ).otherwise(F.col("order_ts")),
            )
            .withColumn("row_reason", reason)
        )

    u = add_columns(u)
    counts = [F.count_if(F.col("row_reason").isNotNull()).alias("rejected")]
    if month:  # raw rows of the month (by corrected time)
        counts.append(F.count_if(month_filter("order_ts_utc", month)).alias("in_month"))
    rej = u.agg(*counts).collect()[0]
    if month:
        stats["raw_rows_month"] = rej.in_month
    hist = u.where(F.col("row_reason").isNull())  # row-level rejects do not enter the history

    # one window pass per order line gives every per-line column AND every stop check
    w_all = Window.partitionBy("order_id", "line_no")
    w_time = w_all.orderBy("exported_at")
    content = F.sha2(F.to_json(F.struct(*[F.col(c) for c in ORDER_COMPARE])), 256)
    bad_status = ~F.col("status").isin(*config.ORDER_STATUSES)
    bad_move = (
        F.col("_prev").isNotNull()
        & (F.col("_prev") != F.col("status"))
        & ~((F.col("_prev") == "pending") & F.col("status").isin("delivered", "cancelled", "returned"))
    )
    w = (
        hist.withColumn("_content", content)
        .withColumn("export_copies", F.count(F.lit(1)).over(w_all).cast("int"))
        .withColumn("_in_file", F.count(F.lit(1)).over(Window.partitionBy("order_id", "line_no", "src_file")))
        .withColumn("_same_stamp", F.count(F.lit(1)).over(Window.partitionBy("order_id", "line_no", "exported_at")))
        .withColumn("_cmin", F.min("_content").over(w_all))
        .withColumn("_cmax", F.max("_content").over(w_all))
        .withColumn("_prev", F.lag("status").over(w_time))
        .withColumn(
            "status_first_exported",
            F.first("status").over(w_time.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)),
        )
        .withColumn("_rn", F.row_number().over(w_all.orderBy(F.col("exported_at").desc())))
        .drop("_content")
        .persist(StorageLevel.DISK_ONLY)
    )
    gross = F.expr("try_cast(quantity * unit_price_ghs AS decimal(14,2))")
    net = F.expr("try_cast(try_cast(quantity * unit_price_ghs AS decimal(14,2)) - discount_ghs AS decimal(14,2))")
    c = w.agg(
        F.count(F.lit(1)).alias("n_x"),
        F.count_if(F.col("_rn") == 1).alias("n_l"),
        F.count_if(bad_status).alias("status"),
        F.count_if(F.col("_in_file") > 1).alias("in_file"),
        F.count_if(F.col("_same_stamp") > 1).alias("same_stamp"),
        F.count_if(F.col("_cmin") != F.col("_cmax")).alias("variants"),
        F.count_if(bad_move).alias("moves"),
        F.count_if(F.col("clock_corrected")).alias("clock_corrected"),
        F.count_if((F.col("_rn") == 1) & (gross.isNull() | net.isNull())).alias("amounts"),
    ).collect()[0]
    stats.update(n_x=c.n_x, n_l=c.n_l, clock_corrected=c.clock_corrected)

    # stop checks, in the same order as before: copy conflicts and backward status changes stop the run
    if c.status:
        require_none(hist.where(bad_status), "orders: unknown status value")
    if c.in_file:
        require_none(
            hist.groupBy("src_file", "order_id", "line_no").count().where("count > 1"),
            "orders: the same order line twice in one export file",
        )
    if c.same_stamp:
        require_none(
            hist.groupBy("order_id", "line_no", "exported_at").count().where("count > 1"),
            "orders: two copies of the same order line share an exported_at: latest copy undecidable",
        )
    if c.variants:
        require_none(
            hist.groupBy("order_id", "line_no").agg(F.countDistinct(content).alias("variants")).where("variants > 1"),
            "orders: a later copy changes more than status (" + ", ".join(ORDER_COMPARE) + ")",
        )
    if c.moves:
        require_none(
            w.where(bad_move).select("order_id", "line_no", F.col("_prev").alias("prev"), "status", "exported_at"),
            "orders: status changed other than pending -> delivered/cancelled/returned",
        )

    exports = w.withColumn("_run_id", F.lit(run_id)).select(*[c for c, _ in schemas.CURATED["order_line_exports"]])

    # latest copy wins (Q9); built uncorrected: the corrections MERGE follows the write
    lines = (
        w.where("_rn = 1")
        .withColumn("gross_ghs", gross)
        .withColumn("discount_ghs_original", F.col("discount_ghs"))
        .withColumn("net_ghs", F.expr("try_cast(gross_ghs - discount_ghs AS decimal(14,2))"))
        .withColumn("is_corrected", F.lit(False))
        .withColumn("corrected_on", F.lit(None).cast("date"))
        .withColumn("correction_reason", F.lit(None).cast("string"))
        .join(F.broadcast(products.select("product_id", "category")), "product_id", "left")
        .withColumn("_run_id", F.lit(run_id))
        .select(*[c for c, _ in schemas.CURATED["order_lines"]])
    )
    if c.amounts:
        require_none(
            lines.where(F.col("gross_ghs").isNull() | F.col("net_ghs").isNull()),
            "orders: gross or net amount does not fit decimal(14,2)",
        )

    # the JSON payload is built only for rejected rows, so it is re-read only when there are any
    full = add_columns(union([d.select(*cols, payload) for d, cols, payload in layouts]))
    rejected = full.where(F.col("row_reason").isNotNull()).select(
        F.lit(run_id).alias("run_id"),
        F.lit("orders").alias("source"),
        "src_file",
        "src_row_index",
        F.concat_ws("|", "order_id", F.col("line_no").cast("string")).alias("business_key"),
        F.date_format("order_ts_utc", "yyyy-MM").alias("period_month"),
        F.col("row_reason").alias("reason_code"),
        F.lit("quarantined").alias("disposition"),
        "raw_payload",
    )
    if not rej.rejected:
        rejected = spark.createDataFrame([], rejected.schema)
    return exports, lines, rejected, stats


def order_rules(clock):
    """The orders stage's rules as stored in the run record (pipeline_runs.rules)."""
    return {
        "clock_correction": clock,
        "clock_window": f"[{config.CLOCK_WINDOW_START}, {config.CLOCK_WINDOW_END}) app -{config.CLOCK_SHIFT_HOURS}h",
        "clock_end_guard": (
            f"[{config.CLOCK_WINDOW_END}, +{config.CLOCK_GUARD_HOURS}h) app: export {config.CLOCK_END_GUARD_EXPORT_BEFORE} "
            f"-> corrected, {config.CLOCK_END_GUARD_EXPORT_AFTER} -> kept, other/both -> stop"
        )
        if clock == "on"
        else None,
        "latest_copy_rule": "latest exported_at wins (Q9)",
        "corrections_rule": "set to Finance's value by one MERGE after tag pre_corrections_<run_id>; corrected_on = raised_on; "
        "duplicates and unmatched never applied (P6-1..P6-5)",
    }


EVENT_RULES = {"duplicate_rule": "earliest arrival, then lowest path, then lowest row index (item A)"}


def catalogue_check(dataset, root):
    """Before Spark: the catalogue file must match the manifest (H). Returns its sha256."""
    prod_rel = config.REFERENCE_FILES["products"]
    sha = file_sha256(os.path.join(root, prod_rel))
    expected = manifest_hash(dataset, prod_rel)
    if expected is not None and expected != sha:
        raise StageStop(config.EXIT_DATA_CHECK, f"{prod_rel} differs from the manifest (sha256 {sha} != {expected})")
    return sha


def products_for(spark, prod_ns):
    """The catalogue a stage joins to: lake.kk.products for single stages (approved, 5.4/5.5); in --stage all the
    products table written earlier in the same run and namespace."""
    prod_table = f"{config.CATALOG}.{prod_ns}.products"
    if not spark.catalog.tableExists(prod_table):
        raise StageStop(config.EXIT_DATA_CHECK, f"{prod_table} does not exist: run --stage reference first")
    # Lineage fix (2026-12-16): the current snapshot may be a maintenance commit (rewrite_manifests / rewrite_data_files,
    # operation 'replace': same rows, no kk.catalogue_sha256 in its summary), which left month runs after maintenance with
    # an empty catalogue checksum. Walk back along the current history: take the checksum from the newest snapshot that
    # carries it, but only across 'replace' commits (data unchanged); any other commit without it -> empty, as before.
    hist = spark.sql(f"""SELECT s.snapshot_id, s.operation, s.summary FROM {prod_table}.history h
                         JOIN {prod_table}.snapshots s ON s.snapshot_id = h.snapshot_id
                         WHERE h.is_current_ancestor ORDER BY h.made_current_at DESC""").collect()
    sha = ""
    for r in hist:
        if (r.summary or {}).get("kk.catalogue_sha256"):
            sha = r.summary["kk.catalogue_sha256"]
            break
        if r.operation != "replace":
            break
    psnap = {"snapshot_id": hist[0].snapshot_id, "summary": {**(hist[0].summary or {}), "kk.catalogue_sha256": sha}}
    return spark.table(prod_table), psnap


def write_reference(spark, root, namespace, run_id, catalogue_sha):
    """Build, check and write products and promotions; read counts back. Returns the stage output.
    correction_list is written by the orders stage."""
    raw = {
        name: read_raw(spark, variant, [os.path.join(root, config.REFERENCE_FILES[name])]).count()
        for name, variant in (("products", "products"), ("promotions", "promotions"))
    }
    products = build_products(spark, root, run_id).cache()
    promotions = build_promotions(spark, root, run_id, products).cache()
    counts = {"products": products.count(), "promotions": promotions.count()}
    say(f"reference: all checks passed before writing: {counts}")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {config.CATALOG}.{namespace}")
    for name in counts:  # check ALL table schemas before writing ANY table
        ensure_table(spark, f"{config.CATALOG}.{namespace}.{name}", schemas.CURATED[name])
    snaps = {}
    for name, df, props in (
        ("products", products, {"kk.catalogue_sha256": catalogue_sha}),
        ("promotions", promotions, None),
    ):
        table = f"{config.CATALOG}.{namespace}.{name}"
        snaps[name] = replace_table(spark, table, df, schemas.CURATED[name], run_id, props)
        say(f"replaced {table}: {counts[name]} rows, snapshot {snaps[name]}")
    rb = {n: snap_total(spark, f"{config.CATALOG}.{namespace}.{n}", snaps[n]) for n in counts}
    # the reference stage never rejects rows: a bad row stops the run (the owner fixes the file), so rejected = 0
    eqs = [
        (
            "products",
            "raw = products + rejected",
            ("raw", None, raw["products"]),
            [("curated", None, rb["products"]), ("rejected", None, 0)],
            [],
        ),
        (
            "promotions",
            "raw = promotions + rejected",
            ("raw", None, raw["promotions"]),
            [("curated", None, rb["promotions"]), ("rejected", None, 0)],
            [],
        ),
    ]
    return {
        "equations": eqs,
        "planned": dict(counts),
        "readback": dict(rb),
        "snaps": snaps,
        "result": {"rows": counts, "catalogue_sha256": catalogue_sha},
    }


# ------------------------------------------------------------------ Finance's corrections (ADR-001)
CORR_REJECT = {
    "duplicate_identical": ("duplicate_correction_identical", "not applied: identical copy of an applied row"),
    "unmatched": ("correction_no_matching_order_line", "quarantined (Q15): not a discount, reported separately"),
}
CORR_COLUMNS = (
    "discount_ghs",
    "net_ghs",
    "is_corrected",
    "corrected_on",
    "correction_reason",
)  # the only columns the MERGE may change


def classify_corrections(spark, root, run_id, lines):
    """Finance's list matched to the order lines ABOUT TO BE WRITTEN; every check runs before any write.
    Returns (correction_list rows, rejected rows, applied rows for the MERGE, stats)."""
    from pyspark.sql import functions as F

    raw_n = read_raw(spark, "corrections", [os.path.join(root, config.REFERENCE_FILES["correction_list"])]).count()
    corr = build_correction_list(spark, root, run_id)  # parse + conflicting-duplicate stops
    keys = lines.select("order_id", "line_no", "gross_ghs", "discount_ghs_original").withColumn("_matched", F.lit(True))
    j = (
        corr.join(keys, ["order_id", "line_no"], "left").withColumn(
            "match_status",
            F.when(F.col("duplicate_status") == "duplicate_identical", "duplicate_identical")
            .when(F.col("_matched"), "applied")
            .otherwise("unmatched"),
        )
    ).cache()
    applied = j.where("match_status = 'applied'")
    require_none(
        applied.where((F.col("correct_discount_ghs") < 0) | (F.col("correct_discount_ghs") > F.col("gross_ghs"))),
        "corrections: a correct discount is below 0 or above the line's gross value",
    )
    out = j.select(*[c for c, _ in schemas.CURATED["correction_list"]])
    raw_name = {
        "order_id": "order_id",
        "line_no": "line_no_raw",
        "correct_discount_ghs": "correct_discount_ghs_raw",
        "reason": "reason",
        "raised_on": "raised_on_raw",
    }  # Finance's own column names in the payload
    if [c for c, _ in schemas.BY_NAME["corrections"].columns] != list(raw_name):
        raise TableSchemaMismatch(f"corrections: declared raw columns differ from the payload names {list(raw_name)}")
    reason = F.when(
        F.col("match_status") == "duplicate_identical", F.lit(CORR_REJECT["duplicate_identical"][0])
    ).otherwise(F.lit(CORR_REJECT["unmatched"][0]))
    disp = F.when(
        F.col("match_status") == "duplicate_identical", F.lit(CORR_REJECT["duplicate_identical"][1])
    ).otherwise(F.lit(CORR_REJECT["unmatched"][1]))
    rejected = j.where("match_status <> 'applied'").select(
        F.lit(run_id).alias("run_id"),
        F.lit("corrections").alias("source"),
        "src_file",
        F.lit(None).cast("bigint").alias("src_row_index"),
        F.concat_ws("|", "order_id", "line_no_raw", F.col("occurrence").cast("string")).alias("business_key"),
        F.lit(None).cast("string").alias("period_month"),
        reason.alias("reason_code"),
        disp.alias("disposition"),
        F.to_json(F.struct(*[F.col(v).alias(k) for k, v in raw_name.items()])).alias("raw_payload"),
    )
    by = {r[0]: r[1] for r in j.groupBy("match_status").count().collect()}
    delta = applied.select(F.sum(F.col("correct_discount_ghs") - F.col("discount_ghs_original"))).collect()[0][0]
    stats = {
        "raw_rows": raw_n,
        "list_rows": j.count(),
        "applied": by.get("applied", 0),
        "duplicate_identical": by.get("duplicate_identical", 0),
        "unmatched": by.get("unmatched", 0),
        "discount_delta": delta if delta is not None else 0,
    }
    return out, rejected, applied.select("order_id", "line_no", "correct_discount_ghs", "raised_on", "reason"), stats


def line_totals(spark, table, snap, where="TRUE"):
    """Count, corrected count and money totals of order_lines in a snapshot (read-back for the reconciliation)."""
    # coalesce: a month with no order lines sums to 0, not NULL
    r = spark.sql(
        f"SELECT count(*) n, count_if(is_corrected) corrected, coalesce(sum(discount_ghs), 0) discount, "
        f"coalesce(sum(net_ghs), 0) net "
        f"FROM {table} VERSION AS OF {snap} WHERE {where}"
    ).collect()[0]
    return {"rows": r.n, "corrected": r.corrected, "discount": r.discount, "net": r.net}


def apply_corrections(spark, table, snap_uncorrected, applied, run_id, month=None):
    """Tag the uncorrected snapshot, then ONE MERGE that sets the corrected columns. Returns (tag, snapshot).
    Month mode: the MERGE target is limited to the month's lines; with no correction in the month there is
    nothing to MERGE and the tagged uncorrected snapshot is the result."""
    from pyspark.sql.types import DateType, DecimalType, IntegerType, StringType, StructField, StructType

    tag = f"pre_corrections_{run_id}"
    spark.sql(f"ALTER TABLE {table} CREATE TAG `{tag}` AS OF VERSION {snap_uncorrected}")
    # Finance's list is tiny: collect the applied rows and rebuild them with an explicit schema, so the MERGE source has
    # no lineage back to the table reads (Spark 4.1 could not plan a MERGE whose source still referenced
    # lake.*.products; task61_output.txt, V1)
    src_schema = StructType(
        [
            StructField("order_id", StringType(), False),
            StructField("line_no", IntegerType(), False),
            StructField("correct_discount_ghs", DecimalType(12, 2), False),
            StructField("raised_on", DateType(), False),
            StructField("reason", StringType(), False),
        ]
    )
    rows = [tuple(r) for r in applied.select(*src_schema.fieldNames()).collect()]
    if not rows:
        return tag, snap_uncorrected
    spark.createDataFrame(rows, src_schema).createOrReplaceTempView("kk_corrections_applied")
    prop = "spark.sql.iceberg.snapshot-property.run_id"  # run_id on the snapshot of a SQL write (Iceberg 1.11 session property)
    spark.conf.set(prop, run_id)
    try:
        spark.sql(f"""MERGE INTO {table} t USING kk_corrections_applied c
                      ON t.order_id = c.order_id AND t.line_no = c.line_no{(" AND " + month_sql("t.order_ts_utc", month)) if month else ""}
                      WHEN MATCHED THEN UPDATE SET t.discount_ghs = c.correct_discount_ghs,
                           t.net_ghs = CAST(t.gross_ghs - c.correct_discount_ghs AS decimal(14,2)),
                           t.is_corrected = true, t.corrected_on = c.raised_on, t.correction_reason = c.reason""")
    finally:
        spark.conf.unset(prop)
    snap = latest_snapshot(spark, table)
    return tag, snap


def check_corrections(spark, table, tag, s_before, s_after, cstats, month=None):
    """Read-back checks of the MERGE; any difference stops with 11 (data committed, run not succeeded).
    Month mode: counts and money are taken over the month's lines (other months keep their own corrections)."""
    where = month_sql("order_ts_utc", month) if month else "TRUE"
    cols = [c for c, _ in schemas.CURATED["order_lines"] if c != "_run_id"]
    keep = [c for c in cols if c not in CORR_COLUMNS]
    b, a = f"{table} VERSION AS OF {s_before}", f"{table} VERSION AS OF {s_after}"
    tb, ta = line_totals(spark, table, s_before, where), line_totals(spark, table, s_after, where)
    tag_snap = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = '{tag}'").collect()
    from pyspark.sql import functions as F

    side = lambda ref, mark: spark.sql(f"SELECT {', '.join(cols)} FROM {ref}").withColumn(mark, F.lit(True)).alias(mark)
    j = side(b, "_b").join(
        side(a, "_a"),
        (F.col("_b.order_id") == F.col("_a.order_id")) & (F.col("_b.line_no") == F.col("_a.line_no")),
        "full_outer",
    )
    in_b, in_a = F.col("_b._b").isNotNull(), F.col("_a._a").isNotNull()

    def differs(names):
        """True where any of the named columns differs between the two sides (nulls compare as values)."""
        out = F.lit(False)
        for n in names:
            out = out | ~F.col(f"_b.{n}").eqNullSafe(F.col(f"_a.{n}"))
        return out

    d_all, d_keep = differs(cols), differs(keep)
    r = j.agg(
        F.count_if(in_a & (~in_b | d_all)).alias("changed"),
        F.count_if(in_a & (~in_b | d_keep)).alias("after_only"),
        F.count_if(in_b & (~in_a | d_keep)).alias("before_only"),
    ).collect()[0]
    changed, other = r.changed, [r.after_only, r.before_only]
    snap_run = spark.sql(f"SELECT summary['run_id'] FROM {table}.snapshots WHERE snapshot_id = {s_after}").collect()[0][
        0
    ]
    no_reason = spark.sql(
        f"SELECT count_if(is_corrected AND correction_reason IS NULL) FROM {a} WHERE {where}"
    ).collect()[0][0]
    d = cstats["discount_delta"]
    checks = {
        "rows unchanged": (tb["rows"], ta["rows"]),
        "corrected lines = applied": (cstats["applied"], ta["corrected"]),
        "uncorrected before": (0, tb["corrected"]),
        "discount moved": (d, ta["discount"] - tb["discount"]),
        "net moved": (-d, ta["net"] - tb["net"]),
        "tag = uncorrected snapshot": ([s_before], [r[0] for r in tag_snap]),
        "lines changed": (cstats["applied"], changed),
        "other columns changed": ([0, 0], other),
        "corrected lines without a reason": (0, no_reason),
    }
    bad = {k: v for k, v in checks.items() if v[0] != v[1]}
    if bad or not snap_run:
        raise StageStop(
            config.EXIT_DATA_CHECK,
            f"corrections: read-back check failed {bad}; MERGE snapshot run_id {snap_run!r}. "
            f"Data are committed; the run is NOT succeeded: re-run",
        )
    say(f"corrections: read-back checks passed: {', '.join(checks)}; MERGE snapshot tagged run_id {snap_run}")
    return {"before": tb, "after": ta, "tag": tag, "tag_snapshot_id": s_before, "merge_snapshot_id": s_after}


def write_events(spark, root, namespace, run_id, prod_ns, month=None, files=None):
    """Full run: replace events and the clickstream rejects. Month mode: replace month M of events and
    the clickstream rejects with period_month = M, from the month's file selection."""
    from pyspark.sql import functions as F

    products, psnap = products_for(spark, prod_ns)
    events, rejected, stats = build_events(spark, root, run_id, products, files, month)
    # events are NOT cached (the write computes them once); the small rejected cache stays.
    # The events counts below are the EXPECTED counts from build_events; the read-back check after the write is the proof.
    rejected = rejected.cache()
    n_ev, n_rej = stats["expected_events"], rejected.count()
    by_reason = {r[0]: r[1] for r in rejected.groupBy("reason_code").count().collect()}
    if stats["raw_rows"] != n_ev + n_rej:  # P3: every raw row is in exactly one place
        raise StageStop(
            config.EXIT_DATA_CHECK,
            f"events: equation does not balance: raw {stats['raw_rows']} != "
            f"events {n_ev} + rejected {n_rej} {by_reason}",
        )
    no_cat, no_pid = stats["expected_without_category"], stats["expected_without_product_id"]
    say(
        f"events: all checks passed before writing: raw {stats['raw_rows']} {stats['raw_by_layout']} = events {n_ev} + "
        f"rejected {n_rej} {by_reason}; events without category {no_cat} (of which product_id null {no_pid}) "
        f"[events counts expected; verified against the written snapshot after the write]"
    )
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {config.CATALOG}.{namespace}")
    ev_table, rj_table = f"{config.CATALOG}.{namespace}.events", f"{config.CATALOG}.{namespace}.rejected_rows"
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {ev_table} ({schemas.curated_ddl('events')}) USING iceberg PARTITIONED BY (days(event_ts))"
    )  # ADR-004
    ensure_table(spark, ev_table, schemas.CURATED["events"])  # check BOTH schemas before writing EITHER
    ensure_rejected_rows(spark, rj_table)  # partitioned layout + guard (ADR-002 C-3)
    # ADR-004: the CURRENT partition spec must be days(event_ts). An evolved table keeps its older monthly files
    # under the old spec; DESCRIBE shows the current spec only.
    spec = [r.data_type for r in spark.sql(f"DESCRIBE TABLE {ev_table}").collect() if r.col_name.startswith("Part ")]
    if spec != ["days(event_ts)"]:
        raise TableSchemaMismatch(f"{ev_table}: current partitioning {spec}, expected ['days(event_ts)'] (ADR-004)")
    props = {
        "kk.products_snapshot_id": psnap["snapshot_id"],
        "kk.catalogue_sha256": psnap["summary"].get("kk.catalogue_sha256", ""),
    }  # H: catalogue as loaded
    if month:
        if rejected.where(F.col("period_month").isNull() | (F.col("period_month") != month)).count():
            raise StageStop(config.EXIT_DATA_CHECK, f"events: a rejected row is not in {month}: nothing written")
        s_ev = replace_month(spark, ev_table, events, schemas.CURATED["events"], run_id, "event_ts", month, props)
        say(f"replaced month {month} of {ev_table}: {n_ev} rows, snapshot {s_ev}")
        where = f"source = 'clickstream' AND period_month = '{month}'"
    else:
        s_ev = replace_table(spark, ev_table, events, schemas.CURATED["events"], run_id, props)
        say(f"replaced {ev_table}: {n_ev} rows, snapshot {s_ev}")
        where = "source = 'clickstream'"
    s_rj = write_partial(spark, rj_table, rejected, schemas.CURATED["rejected_rows"], run_id, where)
    say(f"replaced {where} rows of {rj_table}: {n_rej} rows, snapshot {s_rj}")
    rb_ev = month_count(spark, ev_table, s_ev, "event_ts", month) if month else snap_total(spark, ev_table, s_ev)
    rb_rj = snap_reasons(
        spark,
        rj_table,
        s_rj,
        "clickstream",
        ("duplicate_event_identical", "null_required_field", "price_unconvertible"),
        month,
    )
    # the written snapshot must match the expected counts exactly, or the run fails
    rb = spark.sql(
        f"SELECT count(*) n, count_if(category IS NULL) c, count_if(product_id IS NULL) p FROM {ev_table} "
        f"VERSION AS OF {s_ev}" + (f" WHERE {month_sql('event_ts', month)}" if month else "")
    ).collect()[0]
    if (rb.n, rb.c, rb.p) != (n_ev, no_cat, no_pid) or rb_ev != n_ev:
        raise StageStop(
            config.EXIT_DATA_CHECK,
            f"events: read-back of snapshot {s_ev} ({rb.n} rows, {rb.c} without category, "
            f"{rb.p} without product_id; snapshot count {rb_ev}) != expected ({n_ev}, {no_cat}, {no_pid})",
        )
    say(
        f"events: read-back of snapshot {s_ev} matches the expected counts: {rb.n} rows (snapshot count {rb_ev}), "
        f"{rb.c} without category, {rb.p} without product_id"
    )
    eqs = [
        (
            "clickstream",
            "raw = events + rejected",
            ("raw", None, stats["raw_rows"]),
            [("curated", None, rb_ev)] + [("rejected", k, v) for k, v in sorted(rb_rj.items())],
            [],
        )
    ]
    return {
        "equations": eqs,
        "planned": {"events": n_ev, "rejected": n_rej},
        "readback": {"events": rb_ev, "rejected": sum(rb_rj.values())},
        "snaps": {"events": s_ev, "rejected_rows": s_rj},
        "result": {
            "raw_rows": stats["raw_rows"],
            "raw_by_layout": stats["raw_by_layout"],
            "events": n_ev,
            "rejected": by_reason,
            "events_without_category": no_cat,
            "events_without_product_id": no_pid,
            **props,
        },
    }


def write_orders(spark, root, namespace, run_id, prod_ns, clock, month=None):
    """Full run: every export copy, the latest copies, Finance's corrections. Month mode: all
    exports are read and every check runs over all of them, but only month M is written to the two order tables and
    the orders rejects; the corrections whose line is in M are re-applied by tag + one MERGE limited to M; Finance's
    whole list is re-classified against all lines and written in full (unmatched refunds stay traceable, unapplied)."""
    from pyspark.sql import functions as F

    products, psnap = products_for(spark, prod_ns)
    exports, lines, rejected, stats = build_orders(spark, root, run_id, products, clock, month)
    rejected = rejected.cache()
    n_x, n_l, n_r = stats["n_x"], stats["n_l"], rejected.count()
    by_reason = {r[0]: r[1] for r in rejected.groupBy("reason_code").count().collect()}
    superseded = n_x - n_l
    if stats["raw_rows"] != n_x + n_r:  # equation 1: raw = copies kept + rejected
        raise StageStop(config.EXIT_DATA_CHECK, f"orders: raw {stats['raw_rows']} != exports {n_x} + rejected {n_r}")
    # equation 2 (one current line per key) is proven after the write by the read-back anti-join (superseded)
    n_corr = stats["clock_corrected"]
    no_cat = lines.where(F.col("category").isNull()).count()
    corr, corr_rej, applied, cstats = classify_corrections(spark, root, run_id, lines)  # every check BEFORE any write
    corr, corr_rej, applied = corr.cache(), corr_rej.cache(), applied.cache()
    if month:  # only the month's lines are written and corrected
        all_counts = {"raw": stats["raw_rows"], "exports": n_x, "lines": n_l, "rejected": n_r}
        exports, lines = (
            exports.where(month_filter("order_ts_utc", month)).cache(),
            lines.where(month_filter("order_ts_utc", month)).cache(),
        )
        rejected = rejected.where(F.col("period_month") == month).cache()
        m_keys = lines.select("order_id", "line_no", F.col("discount_ghs_original").alias("_orig"))
        applied = applied.join(m_keys, ["order_id", "line_no"]).cache()
        delta_m = applied.select(F.sum(F.col("correct_discount_ghs") - F.col("_orig"))).collect()[0][0]
        applied = applied.drop("_orig")
        mstats = {
            **cstats,
            "applied": applied.count(),
            "discount_delta": delta_m if delta_m is not None else 0,
            "applied_all_months": cstats["applied"],
        }
        n_x, n_l, n_r = exports.count(), lines.count(), rejected.count()
        all_counts.update(clock_corrected=n_corr, without_category=no_cat)  # whole history, logged below
        n_corr, no_cat = exports.where("clock_corrected").count(), lines.where(F.col("category").isNull()).count()
        by_reason = {r[0]: r[1] for r in rejected.groupBy("reason_code").count().collect()}
        superseded = n_x - n_l
        if stats["raw_rows_month"] != n_x + n_r:
            raise StageStop(
                config.EXIT_DATA_CHECK,
                f"orders {month}: raw {stats['raw_rows_month']} != exports {n_x} + rejected {n_r}",
            )
        say(
            f"orders {month}: all months checked {all_counts}; month slice: raw {stats['raw_rows_month']} = exports {n_x} + "
            f"rejected {n_r}; corrections in the month {mstats['applied']} (of {cstats['applied']} applicable), discount to move {mstats['discount_delta']}"
        )
    else:
        mstats = cstats
    say(
        f"orders: all checks passed before writing: raw {stats['raw_rows_month'] if month else stats['raw_rows']} "
        f"({stats['files']} files) = exports {n_x} + "
        f"rejected {n_r} {by_reason}; exports {n_x} = order_lines {n_l} + superseded {superseded}; "
        f"clock_correction={clock}: {n_corr} copies corrected; lines without category {no_cat}; corrections: list "
        f"{cstats['list_rows']} = applied {cstats['applied']} + duplicate {cstats['duplicate_identical']} + unmatched "
        f"{cstats['unmatched']}, discount to move {cstats['discount_delta']}"
    )
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {config.CATALOG}.{namespace}")
    tables = {
        n: f"{config.CATALOG}.{namespace}.{n}"
        for n in ("order_line_exports", "order_lines", "correction_list", "rejected_rows")
    }
    for n in ("order_line_exports", "order_lines"):
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {tables[n]} ({schemas.curated_ddl(n)}) USING iceberg PARTITIONED BY (months(order_ts_utc))"
        )
    ensure_rejected_rows(
        spark, tables["rejected_rows"]
    )  # partitioned layout + guard (ADR-002 C-3), before ensure_table
    for n, t in tables.items():  # check ALL schemas before writing ANY table
        ensure_table(spark, t, schemas.CURATED[n])
    for n in ("order_line_exports", "order_lines"):
        spec = [
            f.name
            for f in spark.sql(f"SELECT * FROM {tables[n]}.partitions LIMIT 0").schema["partition"].dataType.fields
        ]
        if spec != ["order_ts_utc_month"]:
            raise TableSchemaMismatch(f"{tables[n]}: partition fields {spec}, expected ['order_ts_utc_month']")
    props = {
        "kk.products_snapshot_id": psnap["snapshot_id"],
        "kk.catalogue_sha256": psnap["summary"].get("kk.catalogue_sha256", ""),
        "kk.clock_correction": clock,
        "kk.clock_window": order_rules(clock)["clock_window"],
    }
    snaps = {}
    if month:
        if rejected.where(F.col("period_month").isNull() | (F.col("period_month") != month)).count():
            raise StageStop(config.EXIT_DATA_CHECK, f"orders: a rejected row is not in {month}: nothing written")

    def put(n, df):
        """Write one order table: the whole table, or only the month being reprocessed."""
        if month:
            return replace_month(spark, tables[n], df, schemas.CURATED[n], run_id, "order_ts_utc", month, props)
        return replace_table(spark, tables[n], df, schemas.CURATED[n], run_id, props)

    what = f"month {month} of " if month else ""
    snaps["order_line_exports"] = put("order_line_exports", exports)
    say(f"replaced {what}{tables['order_line_exports']}: {n_x} rows, snapshot {snaps['order_line_exports']}")
    snaps["order_lines"] = put("order_lines", lines)
    s_uncorrected = snaps["order_lines"]
    say(f"replaced {what}{tables['order_lines']}: {n_l} rows (uncorrected), snapshot {s_uncorrected}")
    tag, snaps["order_lines"] = apply_corrections(spark, tables["order_lines"], s_uncorrected, applied, run_id, month)
    say(
        f"tagged {tag} = snapshot {s_uncorrected}; MERGE applied {mstats['applied']} corrections"
        f"{' (none in the month: no MERGE)' if snaps['order_lines'] == s_uncorrected else ''}, snapshot {snaps['order_lines']}"
    )
    snaps["correction_list"] = replace_table(
        spark, tables["correction_list"], corr, schemas.CURATED["correction_list"], run_id
    )
    say(
        f"replaced {tables['correction_list']}: {cstats['list_rows']} rows with match_status, snapshot {snaps['correction_list']}"
    )
    rj_where = (
        f"(source = 'orders' AND period_month = '{month}') OR source = 'corrections'"
        if month
        else "source IN ('orders', 'corrections')"
    )
    snaps["rejected_rows"] = write_partial(
        spark,
        tables["rejected_rows"],
        rejected.unionByName(corr_rej),
        schemas.CURATED["rejected_rows"],
        run_id,
        rj_where,
    )
    say(
        f"replaced {rj_where} rows of {tables['rejected_rows']}: {n_r} + "
        f"{cstats['duplicate_identical'] + cstats['unmatched']} rows, snapshot {snaps['rejected_rows']}"
    )
    audit = check_corrections(spark, tables["order_lines"], tag, s_uncorrected, snaps["order_lines"], mstats, month)
    if month:
        rb_x = month_count(spark, tables["order_line_exports"], snaps["order_line_exports"], "order_ts_utc", month)
        rb_l = month_count(spark, tables["order_lines"], snaps["order_lines"], "order_ts_utc", month)
    else:
        rb_x = snap_total(spark, tables["order_line_exports"], snaps["order_line_exports"])
        rb_l = snap_total(spark, tables["order_lines"], snaps["order_lines"])
    rb_c = snap_total(spark, tables["correction_list"], snaps["correction_list"])
    rb_ms = {
        r[0]: r[1]
        for r in spark.sql(
            f"SELECT match_status, count(*) FROM {tables['correction_list']} VERSION AS OF "
            f"{snaps['correction_list']} GROUP BY match_status"
        ).collect()
    }
    rb_cr = snap_reasons(
        spark, tables["rejected_rows"], snaps["rejected_rows"], "corrections", tuple(v[0] for v in CORR_REJECT.values())
    )
    rb_rj = snap_reasons(
        spark,
        tables["rejected_rows"],
        snaps["rejected_rows"],
        "orders",
        ("customer_id_unparseable", "null_required_field"),
        month,
    )
    rb_sup = spark.sql(  # superseded = history copies that are not the current copy
        f"SELECT count(*) FROM {tables['order_line_exports']} VERSION AS OF {snaps['order_line_exports']} x "
        f"LEFT ANTI JOIN {tables['order_lines']} VERSION AS OF {s_uncorrected} l "
        f"ON x.order_id = l.order_id AND x.line_no = l.line_no AND x.export_date = l.export_date "
        f"AND x.src_file = l.src_file{(' WHERE ' + month_sql('x.order_ts_utc', month)) if month else ''}"
    ).collect()[0][0]
    eqs = [
        (
            "orders",
            "raw = order_line_exports + rejected",
            ("raw", None, stats["raw_rows_month"] if month else stats["raw_rows"]),
            [("history", None, rb_x)] + [("rejected", k, v) for k, v in sorted(rb_rj.items())],
            [],
        ),
        (
            "orders",
            "order_line_exports = order_lines + superseded",
            ("history", None, rb_x),
            [("curated", None, rb_l), ("superseded", None, rb_sup)],
            [],
        ),
        (
            "corrections",
            "raw = correction_list",
            ("raw", None, cstats["raw_rows"]),
            [("curated", None, rb_c)],
            [("flagged", "duplicate_identical", rb_ms.get("duplicate_identical", 0))],
        ),
        (
            "corrections",
            "correction_list = applied + duplicate + unmatched",
            ("curated", None, rb_c),
            [
                ("applied", None, rb_ms.get("applied", 0)),
                ("rejected", CORR_REJECT["duplicate_identical"][0], rb_cr[CORR_REJECT["duplicate_identical"][0]]),
                ("rejected", CORR_REJECT["unmatched"][0], rb_cr[CORR_REJECT["unmatched"][0]]),
            ],
            [],
        ),
    ]
    return {
        "equations": eqs,
        "planned": {
            "order_line_exports": n_x,
            "order_lines": n_l,
            "rejected": n_r,
            "superseded": superseded,
            "correction_list": cstats["list_rows"],
            "applied": cstats["applied"],  # applied: whole list (global)
            "duplicate_identical": cstats["duplicate_identical"],
            "unmatched": cstats["unmatched"],
        },
        "readback": {
            "order_line_exports": rb_x,
            "order_lines": rb_l,
            "rejected": sum(rb_rj.values()),
            "superseded": rb_sup,
            "correction_list": rb_c,
            "applied": rb_ms.get("applied", 0),
            "duplicate_identical": rb_cr[CORR_REJECT["duplicate_identical"][0]],
            "unmatched": rb_cr[CORR_REJECT["unmatched"][0]],
        },
        "snaps": snaps,
        "result": {
            "raw_rows": stats["raw_rows_month"] if month else stats["raw_rows"],
            "files": stats["files"],
            "exports": n_x,
            "order_lines": n_l,
            "month": month,
            "corrections_applied_in_month": mstats["applied"] if month else None,
            "superseded": superseded,
            "rejected": by_reason,
            "clock_corrected_copies": n_corr,
            "clock_end_guard": stats.get("clock_end_guard"),
            "lines_without_category": no_cat,
            **props,
            "corrections": {
                **{k: v for k, v in cstats.items() if k != "discount_delta"},
                "discount_delta": str(cstats["discount_delta"]),
                "discount_delta_written": str(mstats["discount_delta"]),
                "tag": audit["tag"],
                "tag_snapshot_id": audit["tag_snapshot_id"],
                "merge_snapshot_id": audit["merge_snapshot_id"],
                "before": {k: str(v) for k, v in audit["before"].items()},
                "after": {k: str(v) for k, v in audit["after"].items()},
            },
        },
    }


# ------------------------------------------------------------------ stages
def gate_or_stop(dataset, root, run_id):
    """The raw-schema gate in-process; anything but PASS stops with the gate's own code before Spark starts."""
    say(f"run {run_id}: raw-schema gate on {root} ...")
    g = check_raw_schemas.run_gate(root, config.MANIFESTS.get(dataset))
    say(
        f"gate {g['status']} (exit {g['exit_code']}): {g['files_found']} files, {len(g['failures'])} failures, "
        f"{len(g['value_problems'])} value problems"
    )
    if g["status"] != "PASS":
        for f in g["failures"][:10]:
            say("  gate failure:", f)
        raise StageStop(g["exit_code"], f"raw-schema gate {g['status']}: nothing was written")
    return {
        "status": g["status"],
        "exit_code": g["exit_code"],
        "files": g["files_found"],
        "failures": len(g["failures"]),
        "value_problems": len(g["value_problems"]),
    }


# ------------------------------------------------------------------ promotion performance (ADR-003)
PROMO_RULES = {
    "revenue_rule": "WORKING ASSUMPTION Q13, pending Finance (definition) and Nana (decision): headline = delivered lines, "
    "net of corrected discounts; pending, cancelled and returned in separate columns, never folded in",
    "attribution_rule": "WORKING ASSUMPTION Q16, pending Nana: promotion sales = lines carrying the promotion's code in its "
    "window; other in-scope sales in the window shown separately (eligible_uncoded), never added",
    "scope_rule": "WORKING ASSUMPTION Q17, pending Marketing: the whole category (the whole store for ALL); the hero product "
    "is an attribute, not a filter",
    "baseline_rule": f"P7-1/C7-1: the {config.BASELINE_DAYS} nearest same-weekday ordinary days, alternating 1..{config.BASELINE_MAX_WEEKS} "
    f"weeks before/after, same hours and scope; promotion days, days outside the order data and "
    f"{', '.join(config.BASELINE_EXCLUDED_DATES)} (Q10) excluded; baseline and lift only with "
    f"{config.BASELINE_DAYS} days. Revenue lift is not profit: no product cost data (C7-3)",
}


def write_promotion_performance(spark, namespace, run_id, src_ns, month=None):
    """One row per promotion: funnel and sales in the window, the baseline on comparable ordinary days, the lift.
    Reads promotions, events and order_lines at fixed snapshots of src_ns; every check runs before the write.
    Built-in Spark SQL only; windows join the facts on the window's DATE as an equality key."""
    from pyspark.sql import functions as F

    C, N, dec, pct = config.CATALOG, config.BASELINE_DAYS, "decimal(16,2)", "decimal(9,2)"
    snaps_in = {}
    for t in ("promotions", "events", "order_lines"):
        full = f"{C}.{src_ns}.{t}"
        if not spark.catalog.tableExists(full):
            raise StageStop(config.EXIT_DATA_CHECK, f"{full} does not exist: run the earlier stages first")
        snaps_in[t] = current_snapshot(spark, full)  # current, not newest: a rolled-back snapshot is never read
        spark.sql(f"SELECT * FROM {full} VERSION AS OF {snaps_in[t]}").createOrReplaceTempView(f"pp_{t}")
    n_promo = spark.table("pp_promotions").count()
    if n_promo == 0:
        raise StageStop(config.EXIT_DATA_CHECK, "promotion_performance: the promotions table is empty")
    # ---- checks before writing
    require_none(
        spark.sql(
            "SELECT promo_code, starts_at_utc, ends_at_utc FROM pp_promotions WHERE NOT (ends_at_utc > starts_at_utc) "
            "OR to_date(starts_at_utc) <> to_date(ends_at_utc - INTERVAL 1 MICROSECOND)"
        ),
        "promotion_performance: a promotion window is not positive or crosses midnight",
    )
    require_none(
        spark.sql("""SELECT a.promo_code AS first, b.promo_code AS second FROM pp_promotions a JOIN pp_promotions b
                              ON a.promo_code < b.promo_code AND a.starts_at_utc < b.ends_at_utc AND b.starts_at_utc < a.ends_at_utc
                              AND (a.scope = 'all' OR b.scope = 'all' OR a.scope_category = b.scope_category)"""),
        "promotion_performance: promotions overlap in time and scope",
    )
    known = ", ".join(f"'{c}'" for c in config.NON_PROMOTION_CODES)
    require_none(
        spark.sql(
            f"SELECT promo_code, count(*) AS lines FROM pp_order_lines WHERE promo_code IS NOT NULL "
            f"AND promo_code NOT IN (SELECT promo_code FROM pp_promotions) AND promo_code NOT IN ({known}) GROUP BY 1"
        ),
        "promotion_performance: order lines carry a code that is neither a calendar promotion nor a known non-promotion code",
    )
    spark.sql("""CREATE OR REPLACE TEMP VIEW pp_coded AS SELECT l.*, p.starts_at_utc AS ws, p.ends_at_utc AS we, p.scope,
                 p.scope_category, p.hero_product_id FROM pp_order_lines l JOIN pp_promotions p ON l.promo_code = p.promo_code""")
    require_none(
        spark.sql(
            "SELECT order_id, line_no, promo_code, order_ts_utc, category FROM pp_coded WHERE NOT (order_ts_utc >= ws "
            "AND order_ts_utc < we AND (scope = 'all' OR category = scope_category))"
        ),
        "promotion_performance: a coded line lies outside its promotion's window or scope",
    )
    n_coded_all = spark.sql("SELECT count(*) FROM pp_order_lines WHERE promo_code IS NOT NULL").collect()[0][0]
    n_attr = spark.sql("SELECT count(*) FROM pp_coded").collect()[0][0]
    n_nonpromo = spark.sql(f"SELECT count(*) FROM pp_order_lines WHERE promo_code IN ({known})").collect()[0][0]
    attr_net = spark.sql("SELECT coalesce(sum(net_ghs), 0) FROM pp_coded").collect()[0][0]
    # ---- baseline days (ADR-003): chosen, recorded, and a lift only with all of them
    d0, d1 = spark.sql("SELECT min(to_date(order_ts_utc)), max(to_date(order_ts_utc)) FROM pp_order_lines").collect()[0]
    excl = ", ".join(f"DATE'{d}'" for d in config.BASELINE_EXCLUDED_DATES)
    spark.sql(f"""CREATE OR REPLACE TEMP VIEW pp_base_win AS
        WITH promo_days AS (SELECT DISTINCT to_date(starts_at_utc) AS d FROM pp_promotions),
        cand AS (SELECT p.promo_code, 2 * k - CASE WHEN side = -1 THEN 1 ELSE 0 END AS rnk,
                        timestampadd(DAY, side * 7 * k, p.starts_at_utc) AS ws, timestampadd(DAY, side * 7 * k, p.ends_at_utc) AS we
                 FROM pp_promotions p LATERAL VIEW explode(sequence(1, {config.BASELINE_MAX_WEEKS})) t1 AS k
                 LATERAL VIEW explode(array(-1, 1)) t2 AS side),
        ok AS (SELECT * FROM cand WHERE to_date(ws) BETWEEN DATE'{d0}' AND DATE'{d1}'
               AND to_date(ws) NOT IN (SELECT d FROM promo_days) AND to_date(ws) NOT IN ({excl}))
        SELECT promo_code, to_date(ws) AS wdate, ws, we FROM
          (SELECT *, row_number() OVER (PARTITION BY promo_code ORDER BY rnk) AS rn FROM ok) WHERE rn <= {N}""")
    spark.sql("""CREATE OR REPLACE TEMP VIEW pp_win AS
        SELECT p.promo_code, 'promo' AS kind, to_date(p.starts_at_utc) AS wdate, p.starts_at_utc AS ws, p.ends_at_utc AS we,
               p.scope, p.scope_category FROM pp_promotions p
        UNION ALL
        SELECT b.promo_code, 'base', b.wdate, b.ws, b.we, p.scope, p.scope_category FROM pp_base_win b JOIN pp_promotions p USING (promo_code)""")
    # ---- per-window measures (same definitions for the promotion window and every baseline window)
    spark.sql("""CREATE OR REPLACE TEMP VIEW pp_ev AS SELECT w.promo_code, w.kind, w.wdate,
          count_if(e.event_type = 'view') AS views, count_if(e.event_type = 'add_to_cart') AS carts,
          count_if(e.event_type = 'purchase') AS purchases
        FROM pp_win w LEFT JOIN pp_events e ON to_date(e.event_ts) = w.wdate AND e.event_ts >= w.ws AND e.event_ts < w.we
          AND (w.scope = 'all' OR e.category = w.scope_category)
        GROUP BY w.promo_code, w.kind, w.wdate""")
    spark.sql("""CREATE OR REPLACE TEMP VIEW pp_od AS SELECT w.promo_code, w.kind, w.wdate, count(DISTINCT l.order_id) AS orders,
          coalesce(sum(l.net_ghs), 0) AS net, coalesce(sum(CASE WHEN l.status = 'delivered' THEN l.net_ghs END), 0) AS net_delivered,
          coalesce(sum(CASE WHEN l.promo_code IS DISTINCT FROM w.promo_code THEN l.net_ghs END), 0) AS net_uncoded
        FROM pp_win w LEFT JOIN pp_order_lines l ON to_date(l.order_ts_utc) = w.wdate AND l.order_ts_utc >= w.ws
          AND l.order_ts_utc < w.we AND (w.scope = 'all' OR l.category = w.scope_category)
        GROUP BY w.promo_code, w.kind, w.wdate""")
    spark.sql("CREATE OR REPLACE TEMP VIEW pp_m AS SELECT * FROM pp_ev JOIN pp_od USING (promo_code, kind, wdate)")
    spark.sql("""CREATE OR REPLACE TEMP VIEW pp_base AS SELECT promo_code, sort_array(collect_list(wdate)) AS dates, count(*) AS days,
          avg(views) AS v, avg(carts) AS c, avg(purchases) AS p, avg(orders) AS o, avg(net) AS n, avg(net_delivered) AS nd
        FROM pp_m WHERE kind = 'base' GROUP BY promo_code""")
    spark.sql("""CREATE OR REPLACE TEMP VIEW pp_promo AS SELECT promo_code, count(DISTINCT order_id) AS promo_orders, count(*) AS promo_lines,
          sum(gross_ghs) AS g, sum(discount_ghs) AS d, sum(net_ghs) AS n,
          sum(CASE WHEN status = 'delivered' THEN net_ghs END) AS nd, sum(CASE WHEN status = 'pending' THEN net_ghs END) AS np,
          sum(CASE WHEN status = 'cancelled' THEN net_ghs END) AS nc, sum(CASE WHEN status = 'returned' THEN net_ghs END) AS nr,
          sum(CASE WHEN product_id = hero_product_id THEN net_ghs END) AS nh
        FROM pp_coded GROUP BY promo_code""")
    full = f"coalesce(b.days, 0) = {N}"

    def lift(wv, bv, name, money=False):  # money lifts are named lift_<name>_ghs
        """SQL for a lift and its percentage, both null unless all baseline days exist."""
        return (
            f"CAST(CASE WHEN {full} THEN {wv} - {bv} END AS {dec}) AS lift_{name}{'_ghs' if money else ''}, "
            f"CAST(CASE WHEN {full} AND {bv} > 0 THEN round(({wv} - {bv}) / {bv} * 100, 2) END AS {pct}) AS lift_{name}_pct"
        )

    out = spark.sql(f"""SELECT p.promo_code, p.promo_name, p.scope, p.scope_category, p.hero_product_id, p.discount_pct,
          p.starts_at_utc, p.ends_at_utc, CAST((unix_timestamp(p.ends_at_utc) - unix_timestamp(p.starts_at_utc)) / 3600 AS int) AS window_hours,
          w.views, w.carts AS add_to_carts, w.purchases,
          CAST(CASE WHEN w.views > 0 THEN w.purchases / w.views END AS decimal(9,4)) AS view_to_purchase,
          coalesce(pr.promo_orders, 0) AS promo_orders, coalesce(pr.promo_lines, 0) AS promo_lines,
          CAST(coalesce(pr.g, 0) AS {dec}) AS promo_gross_ghs, CAST(coalesce(pr.d, 0) AS {dec}) AS promo_discount_ghs,
          CAST(coalesce(pr.n, 0) AS {dec}) AS promo_net_ghs, CAST(coalesce(pr.nd, 0) AS {dec}) AS promo_net_delivered_ghs,
          CAST(coalesce(pr.np, 0) AS {dec}) AS promo_net_pending_ghs, CAST(coalesce(pr.nc, 0) AS {dec}) AS promo_net_cancelled_ghs,
          CAST(coalesce(pr.nr, 0) AS {dec}) AS promo_net_returned_ghs, CAST(coalesce(pr.nh, 0) AS {dec}) AS promo_net_hero_ghs,
          w.orders AS window_orders, CAST(w.net AS {dec}) AS window_net_ghs, CAST(w.net_delivered AS {dec}) AS window_net_delivered_ghs,
          CAST(w.net_uncoded AS {dec}) AS eligible_uncoded_net_ghs,
          coalesce(b.dates, CAST(array() AS array<date>)) AS baseline_dates, CAST(coalesce(b.days, 0) AS int) AS baseline_days,
          CASE WHEN {full} THEN 'full' WHEN coalesce(b.days, 0) = 0 THEN 'none' ELSE 'insufficient' END AS baseline_quality,
          CAST(CASE WHEN {full} THEN b.v END AS {dec}) AS base_views, CAST(CASE WHEN {full} THEN b.c END AS {dec}) AS base_add_to_carts,
          CAST(CASE WHEN {full} THEN b.p END AS {dec}) AS base_purchases, CAST(CASE WHEN {full} THEN b.o END AS {dec}) AS base_orders,
          CAST(CASE WHEN {full} THEN b.n END AS {dec}) AS base_net_ghs, CAST(CASE WHEN {full} THEN b.nd END AS {dec}) AS base_net_delivered_ghs,
          {lift("w.views", "b.v", "views")}, {lift("w.carts", "b.c", "add_to_carts")}, {lift("w.purchases", "b.p", "purchases")},
          {lift("w.orders", "b.o", "orders")}, {lift("w.net", "b.n", "net", True)}, {lift("w.net_delivered", "b.nd", "net_delivered", True)}
        FROM pp_promotions p JOIN (SELECT * FROM pp_m WHERE kind = 'promo') w ON w.promo_code = p.promo_code
        LEFT JOIN pp_promo pr ON pr.promo_code = p.promo_code LEFT JOIN pp_base b ON b.promo_code = p.promo_code""")
    for k, v in PROMO_RULES.items():
        out = out.withColumn(k, F.lit(v))
    out = out.withColumn("_run_id", F.lit(run_id))
    out = out.select(
        *[F.col(c).cast(t) if t != "array<date>" else F.col(c) for c, t in schemas.CURATED["promotion_performance"]]
    ).cache()
    n_rows = out.count()
    tot = out.agg(F.sum("promo_lines").alias("lines"), F.sum("promo_net_ghs").alias("net")).collect()[0]
    quality = {r[0]: r[1] for r in out.groupBy("baseline_quality").count().collect()}
    if n_rows != n_promo or tot.lines != n_attr or tot.net != attr_net:
        raise StageStop(
            config.EXIT_DATA_CHECK,
            f"promotion_performance: built rows {n_rows} vs promotions {n_promo}; lines "
            f"{tot.lines} vs attributed {n_attr}; net {tot.net} vs attributed {attr_net}",
        )
    say(
        f"promotion_performance: all checks passed before writing: {n_rows} promotions; coded lines {n_coded_all} = attributed "
        f"{n_attr} + outside window or scope 0 + not a calendar promotion {n_nonpromo}; promotion net {attr_net}; baseline quality {quality}"
    )
    # ---- write (one commit) and read back
    table = f"{C}.{namespace}.promotion_performance"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {C}.{namespace}")
    ensure_table(spark, table, schemas.CURATED["promotion_performance"])
    props = {f"kk.{t}_snapshot_id": sid for t, sid in snaps_in.items()}
    affected = None
    if month:
        # Rewrite ONLY the affected promotions. Affected = the window, or any of its stored OR newly
        # selected baseline days, lies in M, or the selected days changed. Completeness is PROVED before writing: every
        # promotion NOT in the set must come out identical to the stored row (else stop: the set would leave stale rows).
        m_start, m_end = month_window(month)
        stored = spark.sql(f"SELECT * FROM {table}").cache()
        key_cols = ("promo_code", "starts_at_utc", "baseline_dates")
        old = {
            r.promo_code: (r.starts_at_utc.date(), sorted(r.baseline_dates)) for r in stored.select(*key_cols).collect()
        }
        new = {
            r.promo_code: (r.starts_at_utc.date(), sorted(r.baseline_dates)) for r in out.select(*key_cols).collect()
        }

        def inm(d):
            """Whether date d falls inside the month being reprocessed."""
            return m_start <= d < m_end

        affected = sorted(
            c
            for c in new
            if c not in old
            or inm(new[c][0])
            or any(inm(d) for d in new[c][1])
            or any(inm(d) for d in old[c][1])
            or new[c][1] != old[c][1]
        )
        gone = sorted(set(old) - set(new))
        if gone:
            raise StageStop(
                config.EXIT_DATA_CHECK,
                f"promotion_performance {month}: stored promotions no longer in the calendar {gone}: "
                f"run the full rebuild",
            )
        cols = [c for c, _ in schemas.CURATED["promotion_performance"] if c != "_run_id"]
        keep = ~F.col("promo_code").isin(*affected) if affected else F.lit(True)
        a_un, s_un = out.where(keep).select(*cols), stored.where(keep).select(*cols)
        stale = a_un.exceptAll(s_un).count() + s_un.exceptAll(a_un).count()
        if stale:
            ex = [r.promo_code for r in a_un.exceptAll(s_un).select("promo_code").limit(5).collect()]
            raise StageStop(
                config.EXIT_DATA_CHECK,
                f"promotion_performance {month}: {stale} row difference(s) OUTSIDE the affected "
                f"set (e.g. {ex}): the affected set is incomplete; nothing written",
            )
        say(
            f"promotion_performance {month}: {len(affected)} affected promotion(s) {affected}; the other {n_rows - len(affected)} "
            f"recomputed and identical to the stored rows (proved before writing)"
        )
        if affected:
            # ONE MERGE keyed on promo_code (the Phase 6 method); the other rows keep their values and earlier run ids.
            # Overwrite-by-filter cannot be used: the table is unpartitioned (one data file) and a filter matching 6 of
            # 74 rows would need part of a file deleted. The source is rebuilt from collected rows with an explicit
            # schema, so it has no lineage back to lake.* reads (as in apply_corrections).
            rows = out.where(F.col("promo_code").isin(*affected)).collect()
            spark.createDataFrame(rows, out.schema).createOrReplaceTempView("kk_promotions_affected")
            sprops = {"run_id": run_id, "kk.month": month, **props}
            for k, v in sprops.items():
                spark.conf.set(f"spark.sql.iceberg.snapshot-property.{k}", str(v))
            try:
                spark.sql(f"""MERGE INTO {table} t USING kk_promotions_affected s ON t.promo_code = s.promo_code
                              WHEN MATCHED THEN UPDATE SET *
                              WHEN NOT MATCHED THEN INSERT *""")
            finally:
                for k in sprops:
                    spark.conf.unset(f"spark.sql.iceberg.snapshot-property.{k}")
            snap = latest_snapshot(spark, table)
            say(f"MERGE updated {len(affected)} affected rows of {table}, snapshot {snap}")
        else:
            snap = None
            say(f"promotion_performance {month}: no promotion depends on {month}: table not written")
    else:
        snap = replace_table(spark, table, out, schemas.CURATED["promotion_performance"], run_id, props)
        say(f"replaced {table}: {n_rows} rows, snapshot {snap}")
    if snap is None:  # nothing written this run: check the version a reader sees now
        snap = current_snapshot(spark, table)
    rb = spark.sql(
        f"SELECT count(*) AS n, coalesce(sum(promo_lines), 0) AS lines, coalesce(sum(promo_net_ghs), 0) AS net "
        f"FROM {table} VERSION AS OF {snap}"
    ).collect()[0]
    if rb.net != attr_net:
        raise StageStop(
            config.EXIT_DATA_CHECK,
            f"promotion_performance: read-back promotion net {rb.net} != attributed lines net "
            f"{attr_net}. Data are committed; the run is NOT succeeded: re-run",
        )
    eqs = [
        ("promotions", "promotions = promotion_performance", ("source", None, n_promo), [("curated", None, rb.n)], []),
        (
            "promotions",
            "coded order lines = attributed + outside window or scope + not a calendar promotion",
            ("coded", None, n_coded_all),
            [
                ("attributed", None, rb.lines),
                ("outside_window_or_scope", None, 0),
                ("not_calendar_promotion", None, n_nonpromo),
            ],
            [],
        ),
    ]
    written = {"promotion_performance": snap} if (not month or affected) else {}
    return {
        "equations": eqs,
        "planned": {"rows": n_rows, "attributed_lines": n_attr},
        "readback": {"rows": rb.n, "attributed_lines": rb.lines},
        "snaps": written,
        "result": {
            "rows": n_rows,
            "baseline_quality": quality,
            "attributed_lines": n_attr,
            "promotion_net": str(attr_net),
            "not_calendar_promotion_lines": n_nonpromo,
            "affected_promotions": affected,
            **props,
        },
    }


REBUILD_ORDER = (
    "reference",
    "orders",
    "events",
    "promotion_performance",
)  # 5.7: orders before events; 7.1: promotions last


MONTH_ORDER = ("orders", "events", "promotion_performance")  # a month run does not rewrite the reference tables


def run_stages(dataset, namespace, stage, clock, month=None):
    """One launcher run: gate, one Spark session, one RunLog, the stage(s), then ONE read-back reconciliation append
    and ONE `succeeded` (K1). stage = reference | orders | events | all (all = the full rebuild);
    month = 'YYYY-MM' reprocesses one month (stage is then 'month')."""
    root = str(config.dataset_root(dataset))
    run_id = os.environ.get(config.ENV_RUN_ID)
    stages = MONTH_ORDER if month else (REBUILD_ORDER if stage == "all" else (stage,))
    sel = month_selection(root, dataset, month) if month else None
    gate = month_gate(dataset, root, run_id, month, sel) if month else gate_or_stop(dataset, root, run_id)
    catalogue_sha = catalogue_check(dataset, root) if "reference" in stages else None
    rules = {"cohort": config.cohort(required=False)}  # from .env via docker compose
    if month:
        rules.update(
            {
                "month": month,
                "month_window": sel["window"],
                "month_files": sel["counts"],
                "promotion_update": "affected promotions only (P8-4)",
            }
        )
        say(
            f"month {month}: read window {sel['window']}; files {sel['counts']}; days without a new-layout folder "
            f"{sel['days_without_new_folder']}"
        )
    if "reference" in stages:
        rules["catalogue_sha256"] = catalogue_sha
    if "orders" in stages:
        rules.update(order_rules(clock))
    if "events" in stages:
        rules.update(EVENT_RULES)
    if "promotion_performance" in stages:
        rules.update(PROMO_RULES)
    prod_ns = (
        namespace if (stage == "all" or month) else config.NAMESPACE
    )  # single stages read lake.kk; --stage all and a month read their own namespace
    spark = get_spark(f"kk-pipeline-{stage}-{run_id}", write=True)
    log = RunLog(spark, namespace, run_id, stage, dataset, rules, month=month)
    try:
        if month:  # a month replaces part of an existing build: never creates tables
            need = (
                "products",
                "promotions",
                "events",
                "order_line_exports",
                "order_lines",
                "correction_list",
                "rejected_rows",
                "promotion_performance",
            )
            missing = [t for t in need if not spark.catalog.tableExists(f"{config.CATALOG}.{namespace}.{t}")]
            if missing:
                raise StageStop(
                    config.EXIT_DATA_CHECK, f"month {month}: lake.{namespace} lacks {missing}: run --stage all first"
                )
        if stage != "all":  # checked before the first write
            check_same_dataset(datasets_in(spark, namespace), dataset, namespace)
        log.open(gate)
        eqs, planned, readback, snaps, results, timing = [], {}, {}, {}, {}, {}
        for st in stages:
            t0 = time.time()
            if st == "reference":
                out = write_reference(spark, root, namespace, run_id, catalogue_sha)
            elif st == "orders":
                out = write_orders(spark, root, namespace, run_id, prod_ns, clock, month)
            elif st == "events":
                out = write_events(spark, root, namespace, run_id, prod_ns, month, sel["files"] if month else None)
            else:
                out = write_promotion_performance(spark, namespace, run_id, prod_ns, month)
            timing[st] = round(time.time() - t0, 1)
            eqs += out["equations"]
            planned.update({f"{st}.{k}": v for k, v in out["planned"].items()})
            readback.update({f"{st}.{k}": v for k, v in out["readback"].items()})
            snaps.update(out["snaps"])  # rejected_rows: the LAST write wins = the final snapshot
            results[st] = out["result"]
            say(
                f"STAGE RESULT {st}: " + json.dumps({**out["result"], "snapshots": out["snaps"], "seconds": timing[st]})
            )
        s_rec = finish_run(log, eqs, planned, readback, snaps, f"month:{month}" if month else "full")
        say(
            "PIPELINE RESULT "
            + json.dumps(
                {
                    "stage": stage,
                    "month": month,
                    "run_id": run_id,
                    "namespace": namespace,
                    "rules": rules,
                    "snapshots": {**snaps, "reconciliation_log": s_rec},
                    "seconds_per_stage": timing,
                }
            )
        )
    except StageStop as e:
        log.failed(e.code, e)
        raise
    except TableSchemaMismatch as e:
        log.failed(config.EXIT_TABLE_SCHEMA, e)
        raise
    finally:
        spark.stop()


def main(argv):
    """Parse the command line, stop if the dataset has no checksum manifest, then run the pipeline."""

    def month_arg(v):
        """Argument type for --month: accept only a calendar month YYYY-MM."""
        if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", v):
            raise argparse.ArgumentTypeError(f"{v!r} is not a calendar month YYYY-MM")
        return v

    ap = argparse.ArgumentParser(description="Kloud Kart pipeline (writes lake.kk; run through jobs/launch.py)")
    what = ap.add_mutually_exclusive_group(required=True)
    what.add_argument(
        "--stage",
        choices=["reference", "events", "orders", "promotion_performance", "all"],
        help="all = the full rebuild in one run: reference, orders, events, promotion_performance (5.7, 7.1)",
    )
    what.add_argument("--month", type=month_arg, help="reprocess one calendar month YYYY-MM (UTC) in an existing build")
    ap.add_argument(
        "--clock-correction",
        default=config.CLOCK_CORRECTION_DEFAULT,
        choices=["on", "off"],
        help="orders stage: Q14 app clock correction (default on)",
    )
    ap.add_argument("--dataset", default="dev", choices=list(config.DATASETS))
    ap.add_argument(
        "--namespace", default=config.NAMESPACE, choices=list(config.NAMESPACES_ALLOWED), help="probe = tests only"
    )
    args = ap.parse_args(argv)
    write_self_check()  # before the gate and before Spark: a direct run stops here (77)
    manifest = config.MANIFESTS.get(args.dataset)
    if manifest is None or not manifest.exists():  # every integrity check depends on it: never run without one
        say(
            f"STOP (exit {EXIT_GATE_FAIL}): no checksum manifest for dataset {args.dataset} ({manifest}): nothing was read or written"
        )
        return EXIT_GATE_FAIL
    try:
        run_stages(args.dataset, args.namespace, args.stage or "month", args.clock_correction, args.month)
    except StageStop as e:
        say(f"STOP (exit {e.code}): {e}")
        return e.code
    except TableSchemaMismatch as e:
        say(f"STOP (exit {config.EXIT_TABLE_SCHEMA}): {e}. Nothing was written to this table.")
        return config.EXIT_TABLE_SCHEMA
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
