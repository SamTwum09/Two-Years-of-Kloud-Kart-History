"""Read-only profiling of the dev export (cohort_1, scale 0.02) to test observations O1-O5.

Exploration only, not part of the pipeline: it reads /home/jovyan/data/dev and writes nothing there.
Parquet files are read with the explicit schemas declared in jobs/kk/schemas.py: no inference, no merging.
The raw-file gate that the pipeline runs first is not repeated here.
Run:  docker compose exec spark spark-submit /home/jovyan/work/experiments/profile_dev.py
"""

import glob
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))
from kk import schemas  # the explicit raw schemas the pipeline uses

spark = SparkSession.builder.appName("kk-dev-profiling").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
D = "/home/jovyan/data/dev"


def raw(variant, *folder_columns):
    """A reader with the declared schema of this raw format; folder names used as columns are declared too."""
    schema = schemas.spark_schema(schemas.BY_NAME[variant])
    for name, kind in folder_columns:
        schema.add(name, kind)
    return spark.read.schema(schema)


def raw_orders(path):
    """Orders come in two declared formats. The footer is read only to pick one; any other type stops the script."""
    kind = pq.read_schema(path).field("customer_id").type
    return raw({pa.int64(): "orders_v1", pa.string(): "orders_v2"}[kind]).parquet(path)


def show(title, df, n=12):
    print(f"\n### {title}")
    df.show(n, truncate=False)


print("session timezone:", spark.conf.get("spark.sql.session.timeZone"))

old = (
    raw("clickstream_legacy")
    .parquet(D + "/clickstream/year=*/month=*")
    .withColumn("src_file", F.input_file_name())
    .cache()
)
new = (
    raw("clickstream_new", ("ingest_date", DateType()))
    .option("basePath", D + "/clickstream")
    .parquet(D + "/clickstream/ingest_date=*")
    .withColumn("src_file", F.input_file_name())
    .cache()
)
prod = raw("products").parquet(D + "/reference/products.parquet").cache()
print("old layout schema:")
old.printSchema()
print("new layout schema:")
new.printSchema()

# ---------------- O1: two clickstream formats ----------------
pct = lambda c, p: F.expr(f"percentile_approx({c}, {p})")
show(
    "O1a old layout price_ghs by event_type",
    old.groupBy("event_type")
    .agg(
        F.count("*").alias("rows"),
        F.sum(F.col("price_ghs").isNull().cast("int")).alias("null_price"),
        F.min("price_ghs").alias("min"),
        pct("price_ghs", 0.5).alias("p50"),
        F.max("price_ghs").alias("max"),
    )
    .orderBy("event_type"),
)
show(
    "O1b new layout price_pesewas by event_type",
    new.groupBy("event_type")
    .agg(
        F.count("*").alias("rows"),
        F.sum(F.col("price_pesewas").isNull().cast("int")).alias("null_price"),
        F.min("price_pesewas").alias("min"),
        pct("price_pesewas", 0.5).alias("p50"),
        F.max("price_pesewas").alias("max"),
    )
    .orderBy("event_type"),
)
ro = (
    old.join(prod, "product_id")
    .where("price_ghs is not null")
    .select((F.col("price_ghs") / F.col("list_price_ghs")).alias("r"))
)
rn = (
    new.join(prod, "product_id")
    .where("price_pesewas is not null")
    .select((F.col("price_pesewas") / F.col("list_price_ghs")).alias("r"))
)
show(
    "O1c event price / catalogue list_price_ghs (old)",
    ro.agg(pct("r", 0.05).alias("p05"), pct("r", 0.5).alias("p50"), pct("r", 0.95).alias("p95")),
)
show(
    "O1d event price / catalogue list_price_ghs (new)",
    rn.agg(pct("r", 0.05).alias("p05"), pct("r", 0.5).alias("p50"), pct("r", 0.95).alias("p95")),
)
show(
    "O1e sample records old (with list price)",
    old.join(prod.select("product_id", "list_price_ghs"), "product_id")
    .where("price_ghs is not null")
    .select("event_id", "event_type", "event_ts", "product_id", "price_ghs", "list_price_ghs")
    .orderBy("event_id"),
    3,
)
show(
    "O1f sample records new (with list price)",
    new.join(prod.select("product_id", "list_price_ghs"), "product_id")
    .where("price_pesewas is not null")
    .select("event_id", "event_type", "event_ts", "product_id", "price_pesewas", "list_price_ghs", "app_version")
    .orderBy("event_id"),
    3,
)
show(
    "O1g event_ts range per layout",
    old.agg(
        F.lit("old").alias("layout"), F.min("event_ts").alias("min_ts"), F.max("event_ts").alias("max_ts")
    ).unionByName(
        new.agg(F.lit("new").alias("layout"), F.min("event_ts").alias("min_ts"), F.max("event_ts").alias("max_ts"))
    ),
)
ho = old.groupBy(F.hour("event_ts").alias("hour")).agg(F.round(F.count("*") / old.count() * 100, 2).alias("old_pct"))
hn = new.groupBy(F.hour("event_ts").alias("hour")).agg(F.round(F.count("*") / new.count() * 100, 2).alias("new_pct"))
show("O1h hour-of-day profile (% of rows)", ho.join(hn, "hour", "full").orderBy("hour"), 24)
show("O1i app_version values (new)", new.groupBy("app_version").count().orderBy(F.desc("count")))
show(
    "O1j July 2025 coverage",
    old.where("event_ts >= '2025-07-01'")
    .agg(
        F.lit("old").alias("layout"),
        F.count("*").alias("rows"),
        F.min("event_ts").alias("min"),
        F.max("event_ts").alias("max"),
    )
    .unionByName(
        new.where("event_ts < '2025-08-01'").agg(
            F.lit("new").alias("layout"),
            F.count("*").alias("rows"),
            F.min("event_ts").alias("min"),
            F.max("event_ts").alias("max"),
        )
    ),
)
both = old.select("event_id").distinct().join(new.select("event_id").distinct(), "event_id")
print("O1k event_ids present in BOTH layouts:", both.count())
show(
    "O1l sample event present in both layouts",
    old.join(both.limit(2), "event_id")
    .select("event_id", "event_type", "event_ts", F.col("price_ghs").alias("price"), F.lit("old").alias("layout"))
    .unionByName(
        new.join(both.limit(2), "event_id").select(
            "event_id", "event_type", "event_ts", (F.col("price_pesewas")).alias("price"), F.lit("new").alias("layout")
        )
    )
    .orderBy("event_id", "layout"),
)

# ---------------- O2: small files ----------------
per_file = new.groupBy("src_file", "ingest_date").agg(F.count("*").alias("rows"))
show(
    "O2a new layout rows per file",
    per_file.agg(F.count("*").alias("files"), F.min("rows"), pct("rows", 0.5).alias("p50"), F.max("rows")),
)
per_day = per_file.groupBy("ingest_date").agg(F.count("*").alias("files"), F.sum("rows").alias("rows"))
show(
    "O2b files per ingest month",
    per_day.groupBy(F.date_format("ingest_date", "yyyy-MM").alias("month"))
    .agg(
        F.count("*").alias("days"),
        F.sum("files").alias("files"),
        F.max("files").alias("max_files_day"),
        F.sum("rows").alias("rows"),
    )
    .orderBy("month"),
    20,
)
show(
    "O2c old layout rows per file",
    old.groupBy("src_file").count().agg(F.count("*").alias("files"), F.min("count"), F.max("count")),
)

# ---------------- O3/O4: orders ----------------
parts = []
for f in sorted(glob.glob(D + "/orders/export_date=*/*.parquet")):
    df = raw_orders(f)
    t = df.schema["customer_id"].dataType.simpleString()
    parts.append(
        df.withColumn("customer_id", F.col("customer_id").cast("string"))
        .withColumn("export_date", F.lit(f.split("export_date=")[1].split("/")[0]))
        .withColumn("cid_type", F.lit(t))
    )
orders = parts[0]
for p in parts[1:]:
    orders = orders.unionByName(p)
orders = orders.cache()
pat = (
    F.when(F.col("customer_id").isNull(), "null")
    .when(F.col("customer_id").rlike("^0[0-9]+$"), "digits, leading zero")
    .when(F.col("customer_id").rlike("^[0-9]+$"), "digits")
    .otherwise("other")
)
show(
    "O3a customer_id pattern by source type",
    orders.groupBy("cid_type", pat.alias("pattern"))
    .agg(F.count("*").alias("rows"), F.min("customer_id").alias("min_value"), F.max("customer_id").alias("max_value"))
    .orderBy("cid_type", "pattern"),
)
show(
    "O3b sample customer_id per type",
    orders.groupBy("cid_type").agg(F.slice(F.sort_array(F.collect_set("customer_id")), 1, 5).alias("examples")),
)
show(
    "O3c non-digit customer_id examples",
    orders.where(pat == "other").groupBy("customer_id").count().orderBy(F.desc("count")),
    10,
)
# Spark 4 runs in ANSI mode: a plain cast of 'C0125844' to BIGINT fails the job (first run proved this).
# Normalise explicitly: digits stay as they are; 'C' + digits -> the digits.
norm = F.when(F.col("customer_id").rlike("^[0-9]+$"), F.col("customer_id").cast("long")).when(
    F.col("customer_id").rlike("^C[0-9]+$"), F.regexp_replace("customer_id", "^C", "").cast("long")
)
show(
    "O3d normalised customer_id range per source type",
    orders.withColumn("cid", norm)
    .groupBy("cid_type")
    .agg(
        F.sum(F.col("cid").isNull().cast("int")).alias("not_normalisable"),
        F.min("cid").alias("min_cid"),
        F.max("cid").alias("max_cid"),
        F.countDistinct("cid").alias("distinct"),
    ),
)
show(
    "O3e clickstream customer_id range",
    old.select("customer_id")
    .union(new.select("customer_id"))
    .agg(
        F.min("customer_id").alias("min"),
        F.max("customer_id").alias("max"),
        F.countDistinct("customer_id").alias("distinct"),
    ),
)
cs_ids = old.select("customer_id").union(new.select("customer_id")).distinct().withColumn("seen", F.lit(1))
oc = orders.select(norm.alias("cid"), "cid_type").where("cid is not null").distinct()
show(
    "O3f order customers (normalised) also seen in clickstream",
    oc.join(cs_ids, oc.cid == cs_ids.customer_id, "left")
    .groupBy("cid_type")
    .agg(F.count("*").alias("distinct_customers"), F.sum(F.coalesce("seen", F.lit(0))).alias("seen_in_clickstream")),
)
era = orders.select(norm.alias("cid"), "cid_type").distinct()
print(
    "O3g customers (normalised) present in BOTH the bigint and string eras:",
    era.where("cid_type='bigint'").select("cid").intersect(era.where("cid_type='string'").select("cid")).count(),
)
show(
    "O3h purchase events: same customer in clickstream and order? (join on order_id, normalised id)",
    new.where("event_type='purchase' and order_id is not null")
    .select("order_id", F.col("customer_id").alias("cs_cid"))
    .distinct()
    .join(orders.select("order_id", norm.alias("o_cid")).distinct(), "order_id")
    .agg(
        F.count("*").alias("matched_orders"),
        F.sum((F.col("cs_cid") == F.col("o_cid")).cast("int")).alias("same_customer"),
    ),
)

show(
    "O4a per export: rows, keys, order_ts and exported_at range",
    orders.groupBy("export_date")
    .agg(
        F.count("*").alias("rows"),
        F.countDistinct("order_id", "line_no").alias("keys"),
        F.min("order_ts").alias("min_order_ts"),
        F.max("order_ts").alias("max_order_ts"),
        F.countDistinct("exported_at").alias("n_exported_at"),
        F.max("exported_at").alias("max_exported_at"),
    )
    .orderBy("export_date"),
    30,
)
show(
    "O4b 2026-01-02 export: rows by order month",
    orders.where("export_date='2026-01-02'")
    .groupBy(F.date_format("order_ts", "yyyy-MM").alias("order_month"))
    .count()
    .orderBy("order_month"),
)
appear = orders.groupBy("order_id", "line_no").agg(
    F.count("*").alias("n"), F.sort_array(F.collect_set("export_date")).alias("exports")
)
show("O4c how many exports each order line appears in", appear.groupBy("n").count().orderBy("n"))
show(
    "O4d export combinations for repeated lines",
    appear.where("n>1").groupBy("exports").count().orderBy(F.desc("count")),
    10,
)
a = orders.where("export_date='2026-01-05'").alias("a")
b = orders.where("export_date='2025-12-02'").alias("b")
j = a.join(b, ["order_id", "line_no"])
cols = [c for c in orders.columns if c not in ("order_id", "line_no", "export_date", "cid_type")]
print("O4e 2026-01-05 lines also in 2025-12-02:", j.count(), "of", a.count())
show(
    "O4f columns that differ between 2026-01-05 and 2025-12-02 copies",
    j.select([F.sum((~F.col(f"a.{c}").eqNullSafe(F.col(f"b.{c}"))).cast("int")).alias(c) for c in cols]),
)
show(
    "O4g sample line in both exports",
    orders.join(j.select("order_id", "line_no").limit(2), ["order_id", "line_no"])
    .select(
        "order_id",
        "line_no",
        "export_date",
        "customer_id",
        "quantity",
        "unit_price_ghs",
        "discount_ghs",
        "status",
        "order_ts",
        "exported_at",
    )
    .orderBy("order_id", "export_date"),
)
dup_in = orders.groupBy("export_date", "order_id", "line_no").count().where("count>1")
print("O4h duplicate keys inside a single export:", dup_in.count())
show("O4i status values", orders.groupBy("status").count().orderBy(F.desc("count")))

# ---------------- O5: event count vs rows ----------------
biz_old = [c for c in old.columns if c != "src_file"]
biz_new = [c for c in new.columns if c not in ("src_file", "ingest_date")]
for name, df, biz in (("old", old, biz_old), ("new", new, biz_new)):
    total = df.count()
    ids = df.select("event_id").distinct().count()
    exact = df.select(*biz).distinct().count()
    print(
        f"O5a {name}: rows={total:,} distinct event_id={ids:,} distinct full rows={exact:,} -> surplus rows={total - ids:,}"
    )
allc = old.select("event_id").union(new.select("event_id"))
print(f"O5b both layouts: rows={allc.count():,} distinct event_id={allc.distinct().count():,}")
g = (
    new.groupBy("event_id")
    .agg(
        F.count("*").alias("n"),
        F.countDistinct("src_file").alias("files"),
        F.countDistinct("ingest_date").alias("days"),
        F.countDistinct(F.concat_ws("|", *[F.col(c).cast("string") for c in biz_new])).alias("variants"),
    )
    .where("n>1")
)
show(
    "O5c new-layout duplicate ids: copies / files / ingest days / content variants",
    g.groupBy("n", "files", "days", "variants").count().orderBy(F.desc("count")),
)
show(
    "O5d sample duplicated event",
    new.join(g.limit(2).select("event_id"), "event_id")
    .select(
        "event_id",
        "event_type",
        "event_ts",
        "price_pesewas",
        "ingest_date",
        F.regexp_extract("src_file", "[^/]+$", 0).alias("file"),
    )
    .orderBy("event_id", "ingest_date"),
)
show("O5e duplicate surplus by ingest month", g.groupBy().agg(F.sum(F.col("n") - 1).alias("surplus_rows")))
# ---------------- Follow-ups raised by the first run ----------------
fname = F.regexp_extract("src_file", "[^/]+$", 0)
show(
    "F1 files whose name is not part-/mb- numbered (new layout)",
    new.where(~fname.rlike("^(part|mb)-[0-9]+\\.parquet$"))
    .groupBy("ingest_date", fname.alias("file"))
    .agg(F.count("*").alias("rows"), F.min("event_ts").alias("min_ts"), F.max("event_ts").alias("max_ts")),
)
dup_ids = g.select("event_id")
rs = new.where(fname.contains("resend"))
print("F2 resend-file rows that duplicate an earlier event_id:", rs.join(dup_ids, "event_id").count(), "of", rs.count())
show(
    "F3 file naming pattern by period",
    new.groupBy(F.regexp_extract(fname, "^[a-z]+", 0).alias("prefix")).agg(
        F.count_distinct("src_file").alias("files"),
        F.min("ingest_date").alias("first_day"),
        F.max("ingest_date").alias("last_day"),
    ),
)
show(
    "F4 event_type vocabulary per layout",
    old.groupBy("event_type")
    .count()
    .withColumn("layout", F.lit("old"))
    .unionByName(new.groupBy("event_type").count().withColumn("layout", F.lit("new")))
    .orderBy("layout", "event_type"),
)
daily = (
    old.select(F.to_date("event_ts").alias("d"))
    .withColumn("layout", F.lit("old"))
    .unionByName(new.select(F.to_date("event_ts").alias("d")).withColumn("layout", F.lit("new")))
)
show(
    "F5 events per day around the layout switch",
    daily.where("d between '2025-07-08' and '2025-07-17'").groupBy("d", "layout").count().orderBy("d"),
    20,
)
show(
    "F6 app_version null share by event month (new)",
    new.groupBy(F.date_format("event_ts", "yyyy-MM").alias("m"))
    .agg(F.round(F.avg(F.col("app_version").isNull().cast("int")) * 100, 1).alias("null_pct"))
    .orderBy("m"),
    20,
)
show(
    "F7 status changes between 2025-12-02 and 2026-01-05 copies",
    j.where(~F.col("a.status").eqNullSafe(F.col("b.status")))
    .groupBy(F.col("b.status").alias("status_2025_12_02"), F.col("a.status").alias("status_2026_01_05"))
    .count()
    .orderBy(F.desc("count")),
)
show(
    "F8 orders lines and clickstream rows per month (seasonality check)",
    orders.where("export_date != '2026-01-05'")
    .groupBy(F.date_format("order_ts", "yyyy-MM").alias("m"))
    .agg(F.count("*").alias("order_lines"))
    .join(daily.groupBy(F.date_format("d", "yyyy-MM").alias("m")).agg(F.count("*").alias("events")), "m", "full")
    .orderBy("m"),
    30,
)
show(
    "F9 zero-price events per layout",
    old.where("price_ghs = 0")
    .groupBy("event_type")
    .count()
    .withColumn("layout", F.lit("old"))
    .unionByName(new.where("price_pesewas = 0").groupBy("event_type").count().withColumn("layout", F.lit("new"))),
)
show(
    "F10 order lines per day around the clickstream gap (12-13 July 2025)",
    orders.where("to_date(order_ts) between '2025-07-10' and '2025-07-15'")
    .groupBy(F.to_date("order_ts").alias("d"))
    .count()
    .orderBy("d"),
)
spark.stop()
