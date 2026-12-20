"""Read-only profiling of products, promotions and Finance corrections in the dev export
(cohort_1, scale 0.02), plus cross-dataset checks with orders and clickstream. Sections P, M, C, X, Y.

Exploration only, not part of the pipeline: reads /home/jovyan/data/dev and writes nothing there.
CSVs are read with an explicit all-string schema (no inference), so bad values are visible, not hidden.
Parquet files are read with the explicit schemas declared in jobs/kk/schemas.py: no inference, no merging.
The raw-file gate that the pipeline runs first is not repeated here.
Run:  docker compose exec spark spark-submit /home/jovyan/work/experiments/profile_reference_dev.py
"""

import glob
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, StringType, StructField, StructType

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))
from kk import schemas  # the explicit raw schemas the pipeline uses

spark = SparkSession.builder.appName("kk-dev-profiling-reference").getOrCreate()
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


def show(title, df, n=15):
    print(f"\n### {title}")
    df.show(n, truncate=False)


def strings(*cols):
    return StructType([StructField(c, StringType(), True) for c in cols])


tdec = lambda c: F.expr(f"try_cast({c} as decimal(12,2))")
tint = lambda c: F.expr(f"try_cast({c} as int)")
tts = lambda c: F.expr(f"try_to_timestamp({c}, 'yyyy-MM-dd HH:mm')")

prod = raw("products").parquet(D + "/reference/products.parquet").cache()
promo_raw = spark.read.csv(
    D + "/reference/promotions.csv",
    header=True,
    schema=strings(
        "promo_code", "promo_name", "category", "hero_product_id", "discount_pct", "starts_at_local", "ends_at_local"
    ),
).cache()
corr_raw = spark.read.csv(
    D + "/corrections/finance_corrections.csv",
    header=True,
    schema=strings("order_id", "line_no", "correct_discount_ghs", "reason", "raised_on"),
).cache()

parts = []
for f in sorted(glob.glob(D + "/orders/export_date=*/*.parquet")):
    parts.append(
        raw_orders(f)
        .withColumn("customer_id", F.col("customer_id").cast("string"))
        .withColumn("export_date", F.lit(f.split("export_date=")[1].split("/")[0]))
    )
orders_all = parts[0]
for p in parts[1:]:
    orders_all = orders_all.unionByName(p)
# Latest copy per order line (handling for F-02, applied here only to profile; not a pipeline decision yet)
w = Window.partitionBy("order_id", "line_no").orderBy(F.desc("exported_at"))
orders = orders_all.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn").cache()
old = raw("clickstream_legacy").parquet(D + "/clickstream/year=*/month=*").cache()
new = (
    raw("clickstream_new", ("ingest_date", DateType()))
    .option("basePath", D + "/clickstream")
    .parquet(D + "/clickstream/ingest_date=*")
    .cache()
)
events = (
    old.select(
        "event_id",
        "event_type",
        "event_ts",
        "product_id",
        "order_id",
        (F.col("price_ghs").cast("decimal(12,2)")).alias("price_ghs"),
    )
    .unionByName(
        new.select(
            "event_id",
            "event_type",
            "event_ts",
            "product_id",
            "order_id",
            (F.col("price_pesewas") / 100).cast("decimal(12,2)").alias("price_ghs"),
        )
    )
    .dropDuplicates(["event_id"])
    .cache()
)
print(
    "rows: products",
    prod.count(),
    "| promotions",
    promo_raw.count(),
    "| corrections",
    corr_raw.count(),
    "| order lines (latest copy)",
    orders.count(),
    "| events (deduplicated)",
    events.count(),
)

# =============== P: product catalogue ===============
print("\nproducts schema:")
prod.printSchema()
show(
    "P1 product_id uniqueness and nulls",
    prod.agg(
        F.count("*").alias("rows"),
        F.countDistinct("product_id").alias("distinct_ids"),
        *[F.sum(F.col(c).isNull().cast("int")).alias(f"null_{c}") for c in prod.columns],
    ),
)
show(
    "P2 blank (empty/whitespace) strings per column",
    prod.agg(*[F.sum((F.trim(F.col(c)) == "").cast("int")).alias(c) for c, t in prod.dtypes if t == "string"]),
)
show(
    "P3 category values",
    prod.groupBy("category")
    .agg(F.count("*").alias("products"), F.countDistinct("subcategory").alias("subcats"))
    .orderBy("category"),
    30,
)
show(
    "P4 category variants after trim+lower (raw vs normalised distinct)",
    prod.agg(
        F.countDistinct("category").alias("raw"), F.countDistinct(F.lower(F.trim("category"))).alias("normalised")
    ),
)
show(
    "P5 subcategories used under more than one category",
    prod.groupBy("subcategory").agg(F.collect_set("category").alias("cats")).where(F.size("cats") > 1),
)
show(
    "P6 list_price_ghs range and validity",
    prod.agg(
        F.min("list_price_ghs").alias("min"),
        F.expr("percentile_approx(list_price_ghs,0.5)").alias("p50"),
        F.max("list_price_ghs").alias("max"),
        F.sum((F.col("list_price_ghs") <= 0).cast("int")).alias("non_positive"),
        F.sum((F.col("list_price_ghs") > 50000).cast("int")).alias("over_50k"),
    ),
)
show(
    "P7 list price by category",
    prod.groupBy("category")
    .agg(F.min("list_price_ghs").alias("min"), F.max("list_price_ghs").alias("max"))
    .orderBy("category"),
    30,
)
show(
    "P8 launched_on range",
    prod.agg(
        F.min("launched_on"), F.max("launched_on"), F.sum(F.col("launched_on").isNull().cast("int")).alias("nulls")
    ),
)
show(
    "P9 product names used by more than one product_id",
    prod.groupBy("product_name")
    .agg(
        F.count("*").alias("ids"),
        F.collect_set("category").alias("cats"),
        F.collect_set("list_price_ghs").alias("prices"),
    )
    .where("ids > 1")
    .orderBy(F.desc("ids")),
    10,
)
show(
    "P10 order product_ids missing from catalogue",
    orders.join(prod, "product_id", "left_anti").agg(
        F.count("*").alias("lines"), F.countDistinct("product_id").alias("distinct_products")
    ),
)
show(
    "P11 event product_ids missing from catalogue (null product_id counted separately)",
    events.join(prod, "product_id", "left_anti")
    .groupBy(F.col("product_id").isNull().alias("product_id_is_null"), "event_type")
    .count()
    .orderBy("event_type"),
)
show(
    "P12 order lines dated before the product's launch",
    orders.join(prod.select("product_id", "launched_on"), "product_id")
    .where(F.to_date("order_ts") < F.col("launched_on"))
    .agg(
        F.count("*").alias("lines"),
        F.countDistinct("product_id").alias("products"),
        F.min(F.datediff(F.col("launched_on"), F.to_date("order_ts"))).alias("min_days_early"),
        F.max(F.datediff(F.col("launched_on"), F.to_date("order_ts"))).alias("max_days_early"),
    ),
)
show(
    "P12b sample lines dated before launch",
    orders.join(prod.select("product_id", "product_name", "launched_on"), "product_id")
    .where(F.to_date("order_ts") < F.col("launched_on"))
    .select("order_id", "line_no", "product_id", "product_name", "launched_on", "order_ts", "unit_price_ghs", "status")
    .orderBy("order_ts"),
    10,
)
r = orders.join(prod.select("product_id", "list_price_ghs"), "product_id").select(
    (F.col("unit_price_ghs") / F.col("list_price_ghs")).alias("r")
)
show(
    "P13 order unit_price_ghs / catalogue list_price_ghs",
    r.agg(
        *[F.expr(f"percentile_approx(r,{q})").alias(f"p{int(q * 100):02d}") for q in (0.01, 0.05, 0.5, 0.95, 0.99)],
        F.min("r").alias("min"),
        F.max("r").alias("max"),
    ),
)
show(
    "P14 order lines whose unit price differs from list price",
    orders.join(prod.select("product_id", "list_price_ghs"), "product_id")
    .groupBy(
        F.when(F.col("unit_price_ghs") == F.col("list_price_ghs"), "equal")
        .when(F.col("unit_price_ghs") < F.col("list_price_ghs"), "below list")
        .otherwise("above list")
        .alias("vs_list"),
        F.col("promo_code").isNotNull().alias("has_promo"),
    )
    .count()
    .orderBy("vs_list", "has_promo"),
)

# =============== M: promotion calendar ===============
pr = (
    promo_raw.withColumn("hero_id", tint("hero_product_id"))
    .withColumn("pct", tint("discount_pct"))
    .withColumn("starts", tts("starts_at_local"))
    .withColumn("ends", tts("ends_at_local"))
    .cache()
)
show(
    "M1 promo_code uniqueness, nulls/blanks per column",
    promo_raw.agg(
        F.count("*").alias("rows"),
        F.countDistinct("promo_code").alias("distinct_codes"),
        *[
            F.sum((F.col(c).isNull() | (F.trim(F.col(c)) == "")).cast("int")).alias(f"empty_{c}")
            for c in promo_raw.columns
        ],
    ),
)
show(
    "M2 unparseable values (raw string kept)",
    pr.where(
        (F.col("starts").isNull() & F.col("starts_at_local").isNotNull())
        | (F.col("ends").isNull() & F.col("ends_at_local").isNotNull())
        | (F.col("hero_id").isNull() & F.col("hero_product_id").isNotNull())
        | (F.col("pct").isNull() & F.col("discount_pct").isNotNull())
    ).select("promo_code", "hero_product_id", "discount_pct", "starts_at_local", "ends_at_local"),
)
show(
    "M3 start/end validity and duration (hours)",
    pr.agg(
        F.min("starts").alias("first_start"),
        F.max("ends").alias("last_end"),
        F.sum((F.col("ends") <= F.col("starts")).cast("int")).alias("end_not_after_start"),
        F.min((F.unix_timestamp("ends") - F.unix_timestamp("starts")) / 3600).alias("min_h"),
        F.max((F.unix_timestamp("ends") - F.unix_timestamp("starts")) / 3600).alias("max_h"),
    ),
)
show(
    "M4 promotion types: name prefix, duration, discount",
    pr.groupBy(F.regexp_extract("promo_name", "^[^:]+", 0).alias("type"))
    .agg(
        F.count("*").alias("promos"),
        F.min((F.unix_timestamp("ends") - F.unix_timestamp("starts")) / 3600).alias("min_h"),
        F.max((F.unix_timestamp("ends") - F.unix_timestamp("starts")) / 3600).alias("max_h"),
        F.min("pct").alias("min_pct"),
        F.max("pct").alias("max_pct"),
        F.sum(F.col("hero_id").isNotNull().cast("int")).alias("with_hero"),
        F.collect_set("category").alias("categories"),
    )
    .orderBy("type"),
    20,
)
show(
    "M5 promotion categories not in the catalogue",
    pr.join(prod.select(F.col("category")).distinct(), "category", "left_anti")
    .groupBy("category")
    .agg(F.count("*").alias("promos"), F.collect_list("promo_code").alias("codes")),
)
show(
    "M6 hero product exists? hero's catalogue category vs promo category",
    pr.where("hero_id is not null")
    .join(prod.select(F.col("product_id").alias("hero_id"), F.col("category").alias("hero_cat")), "hero_id", "left")
    .groupBy(
        F.col("hero_cat").isNull().alias("hero_missing"),
        (F.col("hero_cat") == F.col("category")).alias("same_category"),
    )
    .count(),
)
show(
    "M7 sample promotions (one per type)",
    pr.withColumn("type", F.regexp_extract("promo_name", "^[^:]+", 0))
    .withColumn("k", F.row_number().over(Window.partitionBy("type").orderBy("starts")))
    .where("k=1")
    .select(
        "promo_code", "promo_name", "category", "hero_product_id", "discount_pct", "starts_at_local", "ends_at_local"
    ),
)
a, b = pr.alias("a"), pr.alias("b")
ov = a.join(
    b,
    (F.col("a.promo_code") < F.col("b.promo_code"))
    & (F.col("a.starts") < F.col("b.ends"))
    & (F.col("b.starts") < F.col("a.ends")),
)
show(
    "M8 overlapping promotion pairs, by whether they can hit the same product",
    ov.groupBy(
        F.when((F.col("a.category") == F.col("b.category")), "same category")
        .when((F.col("a.category") == "ALL") | (F.col("b.category") == "ALL"), "one is ALL")
        .otherwise("different categories")
        .alias("kind")
    ).count(),
)
show(
    "M9 sample overlapping pairs that can hit the same product",
    ov.where(
        (F.col("a.category") == F.col("b.category")) | (F.col("a.category") == "ALL") | (F.col("b.category") == "ALL")
    )
    .select(
        "a.promo_code",
        "a.category",
        "a.starts_at_local",
        "a.ends_at_local",
        "b.promo_code",
        "b.category",
        "b.starts_at_local",
        "b.ends_at_local",
    )
    .orderBy("a.starts"),
    10,
)

# promo codes on orders
show(
    "M10 order lines by promo_code presence and discount",
    orders.groupBy(
        F.col("promo_code").isNotNull().alias("has_promo"),
        F.when(F.col("discount_ghs") > 0, "discount>0")
        .when(F.col("discount_ghs") == 0, "discount=0")
        .otherwise("discount null/neg")
        .alias("disc"),
    )
    .count()
    .orderBy("has_promo", "disc"),
)
show(
    "M11 promo codes on orders that are not in the calendar",
    orders.where("promo_code is not null")
    .join(pr, "promo_code", "left_anti")
    .groupBy("promo_code")
    .count()
    .orderBy(F.desc("count")),
    10,
)
op = (
    orders.where("promo_code is not null")
    .join(pr.select("promo_code", F.col("category").alias("p_cat"), "hero_id", "pct", "starts", "ends"), "promo_code")
    .join(prod.select("product_id", F.col("category").alias("prod_cat")), "product_id", "left")
    .cache()
)
inwin = (F.col("order_ts") >= F.col("starts")) & (F.col("order_ts") < F.col("ends"))
show(
    "M12 promo-coded lines: order_ts inside the promotion window? (window read as UTC = Accra local)",
    op.groupBy(inwin.alias("in_window")).count(),
)
off_h = F.when(
    F.col("order_ts") < F.col("starts"), (F.unix_timestamp("order_ts") - F.unix_timestamp("starts")) / 3600
).otherwise((F.unix_timestamp("order_ts") - F.unix_timestamp("ends")) / 3600)
show(
    "M13 lines outside window: hours before start (-) / after end (+), bucketed",
    op.where(~inwin).groupBy(F.floor(off_h).alias("hour_offset")).count().orderBy("hour_offset"),
    40,
)
show(
    "M14 promo-coded lines: product category matches promotion?",
    op.groupBy(
        F.when(F.col("p_cat") == "ALL", "promo is ALL")
        .when(F.col("p_cat") == F.col("prod_cat"), "category match")
        .when(F.col("product_id") == F.col("hero_id"), "hero product only")
        .otherwise("MISMATCH")
        .alias("match")
    ).count(),
)
exp = F.col("unit_price_ghs") * F.col("quantity") * F.col("pct") / 100
show(
    "M15 recorded discount vs unit_price*qty*pct (rounded to 0.01), by channel",
    op.groupBy(
        "channel",
        F.when(F.abs(F.col("discount_ghs") - F.round(exp, 2)) <= 0.01, "matches pct")
        .when(F.col("discount_ghs") == 0, "zero discount")
        .otherwise("other")
        .alias("discount_check"),
    )
    .count()
    .orderBy("channel", "discount_check"),
)
show(
    "M16 sample promo-coded lines with zero discount",
    op.where("discount_ghs = 0")
    .select(
        "order_id",
        "line_no",
        "channel",
        "promo_code",
        "pct",
        "quantity",
        "unit_price_ghs",
        "discount_ghs",
        "order_ts",
        "status",
    )
    .orderBy("order_ts"),
    5,
)
show(
    "M17 discount > 0 without promo_code (by channel)",
    orders.where("promo_code is null and discount_ghs > 0").groupBy("channel").count(),
)
show(
    "M18 channels",
    orders.groupBy("channel")
    .agg(
        F.count("*").alias("lines"),
        F.sum(F.col("promo_code").isNotNull().cast("int")).alias("promo_lines"),
        F.sum((F.col("promo_code").isNotNull() & (F.col("discount_ghs") == 0)).cast("int")).alias("promo_zero_disc"),
    )
    .orderBy("channel"),
)
show(
    "M19 promo-coded zero-discount lines by month (does the pattern have a start date?)",
    op.where("discount_ghs = 0")
    .groupBy(F.date_format("order_ts", "yyyy-MM").alias("m"), "channel")
    .count()
    .orderBy("m"),
    30,
)

# =============== C: Finance corrections ===============
cr = (
    corr_raw.withColumn("line", tint("line_no"))
    .withColumn("corr", tdec("correct_discount_ghs"))
    .withColumn("raised", F.expr("try_cast(raised_on as date)"))
    .cache()
)
show(
    "C1 counts, keys and empties",
    cr.agg(
        F.count("*").alias("rows"),
        F.countDistinct("order_id", "line_no").alias("distinct_keys"),
        *[
            F.sum((F.col(c).isNull() | (F.trim(F.col(c)) == "")).cast("int")).alias(f"empty_{c}")
            for c in corr_raw.columns
        ],
    ),
)
show(
    "C2 unparseable values",
    cr.where((F.col("line").isNull()) | (F.col("corr").isNull()) | (F.col("raised").isNull())).select(
        "order_id", "line_no", "correct_discount_ghs", "reason", "raised_on"
    ),
)
show(
    "C3 duplicate keys (and whether the duplicates conflict)",
    cr.groupBy("order_id", "line_no")
    .agg(
        F.count("*").alias("n"),
        F.collect_set("correct_discount_ghs").alias("values"),
        F.collect_set("reason").alias("reasons"),
    )
    .where("n > 1"),
)
show(
    "C4 reasons and raised_on",
    cr.groupBy("reason", "raised_on")
    .agg(F.count("*").alias("rows"), F.min("corr").alias("min"), F.max("corr").alias("max"))
    .orderBy(F.desc("rows")),
)
show(
    "C5 order_id formats",
    cr.groupBy(
        F.regexp_replace(F.regexp_replace("order_id", "[0-9]", "9"), "9+", "9…").alias("pattern"),
        F.length("order_id").alias("len"),
    ).count(),
)
show(
    "C5b order_id formats in orders",
    orders.groupBy(
        F.regexp_replace(F.regexp_replace("order_id", "[0-9]", "9"), "9+", "9…").alias("pattern"),
        F.length("order_id").alias("len"),
    )
    .count()
    .orderBy("len"),
)
ol = orders.select(
    "order_id",
    F.col("line_no").alias("line"),
    "quantity",
    "unit_price_ghs",
    F.col("discount_ghs").alias("orig_disc"),
    "promo_code",
    "channel",
    "status",
    "order_ts",
    "export_date",
)
m = cr.join(ol, ["order_id", "line"], "left")
oid = orders.select("order_id").distinct().withColumn("order_found", F.lit(True))
m = m.join(oid, "order_id", "left").cache()
show(
    "C6 match status",
    m.groupBy(
        F.col("quantity").isNotNull().alias("line_matched"),
        F.coalesce("order_found", F.lit(False)).alias("order_id_found"),
        "reason",
    ).count(),
)
show(
    "C7 unmatched corrections in full",
    m.where("quantity is null").select("order_id", "line_no", "correct_discount_ghs", "reason", "order_found"),
)
show(
    "C8 unmatched ids after trimming/upper-casing",
    m.where("quantity is null")
    .select("order_id", F.upper(F.trim("order_id")).alias("normalised"))
    .join(
        orders.select(F.col("order_id").alias("normalised"))
        .distinct()
        .withColumn("found_after_normalising", F.lit(True)),
        "normalised",
        "left",
    ),
)
show(
    "C8b order_id numeric range in orders vs unmatched corrections",
    orders.select(F.regexp_extract("order_id", "[0-9]+", 0).cast("long").alias("n"))
    .agg(F.lit("orders").alias("src"), F.min("n").alias("min"), F.max("n").alias("max"))
    .unionByName(
        m.where("quantity is null")
        .select(F.regexp_extract("order_id", "[0-9]+", 0).cast("long").alias("n"))
        .agg(F.lit("unmatched corrections").alias("src"), F.min("n").alias("min"), F.max("n").alias("max"))
    ),
)
gross = F.col("quantity") * F.col("unit_price_ghs")
show(
    "C9 matched corrections (all rows, duplicates included): corrected vs original discount vs line gross",
    m.where("quantity is not null")
    .groupBy("reason")
    .agg(
        F.count("*").alias("rows"),
        F.sum((F.col("corr") == F.col("orig_disc")).cast("int")).alias("no_change"),
        F.sum((F.col("corr") > F.col("orig_disc")).cast("int")).alias("increase"),
        F.sum((F.col("corr") < F.col("orig_disc")).cast("int")).alias("decrease"),
        F.sum((F.col("corr") < 0).cast("int")).alias("negative"),
        F.sum((F.col("corr") > gross).cast("int")).alias("exceeds_gross"),
        F.max(F.col("corr") / gross).alias("max_share_of_gross"),
        F.sum(F.col("corr") - F.col("orig_disc")).alias("discount_change_ghs"),
    ),
)
show(
    "C10 matched corrections: sample with order context",
    m.where("quantity is not null")
    .select(
        "order_id",
        "line",
        "reason",
        "channel",
        "promo_code",
        "status",
        "quantity",
        "unit_price_ghs",
        "orig_disc",
        "corr",
        (F.col("corr") / gross).cast("decimal(6,3)").alias("share_of_gross"),
    )
    .orderBy("reason", "order_id"),
    40,
)
show(
    "C11 corrections whose line was cancelled or returned",
    m.where("status in ('cancelled','returned')").select("order_id", "line", "reason", "status", "orig_disc", "corr"),
)
show(
    "C12 corrected lines that sit in the re-exported month (F-02)",
    orders_all.join(cr.select("order_id", F.col("line").alias("line_no")), ["order_id", "line_no"])
    .groupBy("order_id", "line_no")
    .agg(F.collect_set("export_date").alias("exports"))
    .where(F.size("exports") > 1),
)
show(
    "C13 promo-coded zero-discount lines: how many does Finance's list correct?",
    op.where("discount_ghs = 0")
    .join(
        cr.dropDuplicates(["order_id", "line"]).select(
            "order_id", F.col("line").alias("line_no"), F.lit(1).alias("corrected")
        ),
        ["order_id", "line_no"],
        "left",
    )
    .groupBy("channel", "promo_code", F.coalesce("corrected", F.lit(0)).alias("in_finance_list"))
    .count(),
)

# =============== X: cross-dataset, revenue vs funnel ===============
show(
    "X1 order-line sanity",
    orders.agg(
        F.sum((F.col("quantity") <= 0).cast("int")).alias("qty<=0"),
        F.max("quantity").alias("max_qty"),
        F.sum((F.col("unit_price_ghs") <= 0).cast("int")).alias("price<=0"),
        F.sum((F.col("discount_ghs") < 0).cast("int")).alias("disc<0"),
        F.sum((F.col("discount_ghs") > F.col("quantity") * F.col("unit_price_ghs")).cast("int")).alias("disc>gross"),
        *[
            F.sum(F.col(c).isNull().cast("int")).alias(f"null_{c}")
            for c in (
                "order_id",
                "line_no",
                "product_id",
                "quantity",
                "unit_price_ghs",
                "discount_ghs",
                "order_ts",
                "status",
            )
        ],
    ),
)
show(
    "X2 dev-scale money by status (latest copy, before corrections)",
    orders.groupBy("status")
    .agg(
        F.count("*").alias("lines"),
        F.sum(F.col("quantity") * F.col("unit_price_ghs")).alias("gross_ghs"),
        F.sum("discount_ghs").alias("discount_ghs"),
        F.sum(F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")).alias("net_ghs"),
    )
    .orderBy(F.desc("lines")),
)
dup_gross = orders_all.agg(
    F.sum(F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")).alias("v")
).first()[0]
one_gross = orders.agg(F.sum(F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")).alias("v")).first()[0]
print(
    f"X3 net GHS all statuses: naive (both Nov copies) {dup_gross} vs latest copy {one_gross} -> overstatement {dup_gross - one_gross}"
)
pe = events.where("event_type = 'purchase'")
show(
    "X4 purchase events vs order lines",
    pe.agg(
        F.count("*").alias("purchase_events"),
        F.sum(F.col("order_id").isNull().cast("int")).alias("no_order_id"),
        F.countDistinct("order_id").alias("distinct_order_ids"),
    ),
)
po = pe.where("order_id is not null").select(
    "order_id", "product_id", F.col("price_ghs").alias("ev_price"), F.to_date("event_ts").alias("ev_day")
)
show(
    "X5 purchase-event order_ids found in orders",
    po.select("order_id")
    .distinct()
    .join(orders.select("order_id").distinct().withColumn("found", F.lit(1)), "order_id", "left")
    .groupBy(F.coalesce("found", F.lit(0)).alias("found_in_orders"))
    .count(),
)
show(
    "X6 orders with / without any purchase event, by channel",
    orders.select("order_id", "channel")
    .distinct()
    .join(po.select("order_id").distinct().withColumn("has_event", F.lit(1)), "order_id", "left")
    .groupBy("channel", F.coalesce("has_event", F.lit(0)).alias("has_purchase_event"))
    .count()
    .orderBy("channel"),
)
pj = po.join(orders.select("order_id", "product_id", "unit_price_ghs", "quantity"), ["order_id", "product_id"])
show(
    "X7 purchase-event price vs order unit price (same order + product; repeated products multiply pairs)",
    pj.groupBy(
        F.when(F.col("ev_price") == F.col("unit_price_ghs"), "equal")
        .when(F.col("ev_price") > F.col("unit_price_ghs"), "event higher")
        .otherwise("event lower")
        .alias("cmp")
    ).count(),
)
show(
    "X8 purchase events per order+product",
    po.groupBy("order_id", "product_id").count().groupBy("count").agg(F.count("*").alias("pairs")).orderBy("count"),
)
show(
    "X9 order lines per order+product (same product on several lines?)",
    orders.groupBy("order_id", "product_id").count().groupBy("count").agg(F.count("*").alias("pairs")).orderBy("count"),
)

# =============== Y: follow-ups raised by the first run ===============
show(
    "Y1 zero-price order lines vs FREEGIFT lines",
    orders.groupBy(
        (F.col("unit_price_ghs") <= 0).alias("price_le_0"), (F.col("promo_code") == "FREEGIFT").alias("is_freegift")
    )
    .agg(
        F.count("*").alias("lines"),
        F.collect_set("channel").alias("channels"),
        F.min("order_ts").alias("first"),
        F.max("order_ts").alias("last"),
    )
    .orderBy("price_le_0", "is_freegift"),
)
show(
    "Y2 FREEGIFT lines: sample with the rest of the same order",
    orders.join(orders.where("promo_code = 'FREEGIFT'").select("order_id").limit(2), "order_id")
    .select(
        "order_id",
        "line_no",
        "product_id",
        "quantity",
        "unit_price_ghs",
        "discount_ghs",
        "promo_code",
        "channel",
        "status",
        "order_ts",
    )
    .orderBy("order_id", "line_no"),
)
show(
    "Y3 flash-sale lines: hero product or any product in the category?",
    op.where("p_cat != 'ALL'")
    .groupBy((F.col("product_id") == F.col("hero_id")).alias("is_hero"))
    .agg(F.count("*").alias("lines"), F.countDistinct("product_id").alias("products")),
)
out = op.where(~inwin)
show(
    "Y4 lines outside window: minutes after end (bucket of 5), by channel",
    out.groupBy(
        "channel", (F.floor((F.unix_timestamp("order_ts") - F.unix_timestamp("ends")) / 300) * 5).alias("min_after_end")
    )
    .count()
    .orderBy("channel", "min_after_end"),
    40,
)
show(
    "Y5 lines outside window: discount applied? which promotions?",
    out.groupBy(
        F.when(F.abs(F.col("discount_ghs") - F.round(exp, 2)) <= 0.01, "full pct")
        .when(F.col("discount_ghs") == 0, "zero")
        .otherwise("other")
        .alias("disc")
    ).agg(F.count("*").alias("lines"), F.countDistinct("promo_code").alias("promos")),
)
show(
    "Y6 timezone test: in-window count if order_ts were shifted by N hours (of all promo-coded lines)",
    op.agg(
        *[
            F.sum(
                (
                    (F.col("order_ts") + F.expr(f"INTERVAL {h} HOURS") >= F.col("starts"))
                    & (F.col("order_ts") + F.expr(f"INTERVAL {h} HOURS") < F.col("ends"))
                ).cast("int")
            ).alias(f"shift_{h:+d}h")
            for h in (-2, -1, 0, 1, 2)
        ]
    ),
)
pw = pr.select("promo_code", F.col("category").alias("p_cat"), "starts", "ends")
cand = (
    orders.withColumnRenamed("promo_code", "line_code")
    .join(prod.select("product_id", F.col("category").alias("prod_cat")), "product_id")
    .join(
        pw,
        ((F.col("p_cat") == F.col("prod_cat")) | (F.col("p_cat") == "ALL"))
        & (F.col("order_ts") >= F.col("starts"))
        & (F.col("order_ts") < F.col("ends")),
    )
)
show(
    "Y7 lines inside an eligible promo window and category: do they carry the code?",
    cand.groupBy(
        F.when(F.col("line_code") == F.col("promo_code"), "carries this code")
        .when(F.col("line_code").isNull(), "no code")
        .otherwise("other code")
        .alias("code"),
        "channel",
    )
    .count()
    .orderBy("code", "channel"),
)
lower = pj.where("ev_price < unit_price_ghs").join(
    orders.select("order_id", "product_id", "promo_code", "discount_ghs"), ["order_id", "product_id"]
)
show(
    "Y8 purchase events priced below the order unit price: promo-coded? ratio",
    lower.groupBy(F.col("promo_code").isNotNull().alias("promo_line")).agg(
        F.count("*").alias("pairs"),
        F.expr("percentile_approx(ev_price / unit_price_ghs, 0.5)").alias("median_ratio"),
        F.min(F.col("ev_price") / F.col("unit_price_ghs")).alias("min_ratio"),
        F.max(F.col("ev_price") / F.col("unit_price_ghs")).alias("max_ratio"),
    ),
)
cd = cr.dropDuplicates(["order_id", "line_no"]).join(ol, ["order_id", "line"])
show(
    "Y9 correction effect with duplicates removed",
    cd.groupBy(F.col("status").isin("cancelled", "returned").alias("cancelled_or_returned")).agg(
        F.count("*").alias("distinct_lines"), F.sum(F.col("corr") - F.col("orig_disc")).alias("extra_discount_ghs")
    ),
)
show(
    "Y10 FS2603A: all promo-coded lines by channel and discount",
    op.where("promo_code = 'FS2603A'")
    .groupBy("channel", (F.col("discount_ghs") > 0).alias("discounted"))
    .count()
    .orderBy("channel"),
)
show(
    "Y11 promo-coded lines by minutes since window start (30-min buckets), by channel: is the app clock shifted?",
    op.where("p_cat != 'ALL'")
    .groupBy(
        "channel",
        (F.floor((F.unix_timestamp("order_ts") - F.unix_timestamp("starts")) / 1800) * 30).alias("min_from_start"),
    )
    .count()
    .orderBy("channel", "min_from_start"),
    30,
)
show(
    "Y12 hour-of-day share of ALL order lines by channel (app vs web clock)",
    orders.groupBy(F.hour("order_ts").alias("h")).pivot("channel", ["app", "web", "whatsapp"]).count().orderBy("h"),
    24,
)
show(
    "Y13 the 18 zero-discount FS2603A app lines outside the window: are they in Finance's list?",
    out.where("discount_ghs = 0")
    .join(
        cr.dropDuplicates(["order_id", "line"]).select("order_id", F.col("line").alias("line_no"), "corr"),
        ["order_id", "line_no"],
        "left",
    )
    .agg(
        F.count("*").alias("lines"),
        F.sum(F.col("corr").isNotNull().cast("int")).alias("in_finance_list"),
        F.min("order_ts"),
        F.max("order_ts"),
    ),
)
late = F.when(F.hour("order_ts").isin(22, 23, 0), 1).otherwise(0)
show(
    "Y14 by month and channel: promo lines after window end, and share of all lines at 22:00-00:59 (shift signal)",
    orders.groupBy(F.date_format("order_ts", "yyyy-MM").alias("m"))
    .pivot("channel", ["app", "web"])
    .agg(F.round(F.avg(late) * 100, 1))
    .join(
        out.groupBy(F.date_format("order_ts", "yyyy-MM").alias("m")).agg(F.count("*").alias("app_lines_after_end")),
        "m",
        "left",
    )
    .orderBy("m"),
    30,
)
ev_t = pe.groupBy("order_id").agg(F.min("event_ts").alias("ev_ts"))
gap = (
    orders.select("order_id", "channel", "order_ts")
    .distinct()
    .join(ev_t, "order_id")
    .withColumn(
        "gap_min",
        F.round((F.unix_timestamp("order_ts") - F.unix_timestamp(F.col("ev_ts").cast("timestamp_ntz"))) / 60, 0),
    )
)
show(
    "Y15 order_ts minus clickstream purchase event time (minutes), by month and channel: median and share near +60",
    gap.groupBy(F.date_format("order_ts", "yyyy-MM").alias("m"))
    .pivot("channel", ["app", "web"])
    .agg(
        F.concat_ws(
            " / ",
            F.expr("percentile_approx(gap_min, 0.5)").cast("string"),
            F.round(F.avg(F.col("gap_min").between(55, 65).cast("int")) * 100, 0).cast("string"),
        )
    )
    .orderBy("m"),
    30,
)
show(
    "Y16 first and last app order with a ~+60 min gap",
    gap.where("channel = 'app' and gap_min between 55 and 65").agg(
        F.min("order_ts"), F.max("order_ts"), F.count("*").alias("orders")
    ),
)
show(
    "Y17 gap distribution for app orders inside vs outside that period",
    gap.where("channel='app'")
    .groupBy(
        F.when((F.col("order_ts") >= "2025-03-01") & (F.col("order_ts") < "2026-05-01"), "2025-03..2026-04")
        .otherwise("other months")
        .alias("period"),
        F.when(F.col("gap_min").between(55, 65), "~+60")
        .when(F.col("gap_min").between(-5, 5), "~0")
        .otherwise("other")
        .alias("gap"),
    )
    .count()
    .orderBy("period", "gap"),
)
spark.stop()
