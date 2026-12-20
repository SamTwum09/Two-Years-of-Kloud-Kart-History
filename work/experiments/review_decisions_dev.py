"""Decision-and-validation review on the dev export (cohort_1, scale 0.02). Sections T, R, S, A, E.

Read-only exploration, not the pipeline. Nothing is corrected or written: the app-clock correction is
only *simulated* as an extra column inside this script to show its effect. Raw timestamps are untouched.
Parquet files are read with the explicit schemas declared in jobs/kk/schemas.py: no inference, no merging.
The raw-file gate that the pipeline runs first is not repeated here.
Run:  docker compose exec spark spark-submit /home/jovyan/work/experiments/review_decisions_dev.py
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

spark = SparkSession.builder.appName("kk-dev-decision-review").getOrCreate()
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


def show(title, df, n=20):
    print(f"\n### {title}")
    df.show(n, truncate=False)


def strings(*cols):
    return StructType([StructField(c, StringType(), True) for c in cols])


# ---------- load (same rules as the earlier profiling) ----------
prod = raw("products").parquet(D + "/reference/products.parquet").cache()
pr = (
    spark.read.csv(
        D + "/reference/promotions.csv",
        header=True,
        schema=strings(
            "promo_code",
            "promo_name",
            "category",
            "hero_product_id",
            "discount_pct",
            "starts_at_local",
            "ends_at_local",
        ),
    )
    .withColumn("hero_id", F.expr("try_cast(hero_product_id as int)"))
    .withColumn("pct", F.expr("try_cast(discount_pct as int)"))
    .withColumn("starts", F.expr("try_to_timestamp(starts_at_local, 'yyyy-MM-dd HH:mm')"))
    .withColumn("ends", F.expr("try_to_timestamp(ends_at_local, 'yyyy-MM-dd HH:mm')"))
    .cache()
)
cr = (
    spark.read.csv(
        D + "/corrections/finance_corrections.csv",
        header=True,
        schema=strings("order_id", "line_no", "correct_discount_ghs", "reason", "raised_on"),
    )
    .withColumn("line_no", F.expr("try_cast(line_no as int)"))
    .withColumn("corr", F.expr("try_cast(correct_discount_ghs as decimal(12,2))"))
    .cache()
)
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
orders_all = orders_all.cache()
w = Window.partitionBy("order_id", "line_no").orderBy(F.desc("exported_at"))
orders = orders_all.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")
norm = F.when(F.col("customer_id").rlike("^[0-9]+$"), F.col("customer_id").cast("long")).when(
    F.col("customer_id").rlike("^C[0-9]+$"), F.regexp_replace("customer_id", "^C", "").cast("long")
)
# Simulated correction (NOT applied to data): app orders recorded in the affected period, minus one hour.
AFFECTED = (
    (F.col("channel") == "app")
    & (F.col("order_ts") >= F.lit("2025-03-01").cast("timestamp"))
    & (F.col("order_ts") < F.lit("2026-05-01 01:00").cast("timestamp"))
)
orders = (
    orders.withColumn("cust", norm)
    .withColumn("affected", AFFECTED)
    .withColumn(
        "order_ts_sim",
        F.when(F.col("affected"), F.col("order_ts") - F.expr("INTERVAL 1 HOUR")).otherwise(F.col("order_ts")),
    )
    .withColumn("gross", F.col("quantity") * F.col("unit_price_ghs"))
    .withColumn("net", F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs"))
).cache()
old = (
    raw("clickstream_legacy")
    .parquet(D + "/clickstream/year=*/month=*")
    .select(
        "event_id",
        "session_id",
        "customer_id",
        "product_id",
        "event_type",
        F.col("event_ts").cast("timestamp").alias("event_ts"),
        (F.col("price_ghs").cast("decimal(12,2)")).alias("price_ghs"),
        "device",
        "order_id",
        F.lit(None).cast("string").alias("app_version"),
    )
)
new = (
    raw("clickstream_new", ("ingest_date", DateType()))
    .option("basePath", D + "/clickstream")
    .parquet(D + "/clickstream/ingest_date=*")
    .select(
        "event_id",
        "session_id",
        "customer_id",
        "product_id",
        "event_type",
        "event_ts",
        (F.col("price_pesewas") / 100).cast("decimal(12,2)").alias("price_ghs"),
        "device",
        "order_id",
        "app_version",
    )
)
events = old.unionByName(new).dropDuplicates(["event_id"]).cache()
pe = events.where("event_type = 'purchase'")
print("session timezone:", spark.conf.get("spark.sql.session.timeZone"))

# =============== T: app timestamp discrepancy ===============
ord_lvl = orders.groupBy("order_id").agg(
    F.first("channel").alias("channel"),
    F.first("cust").alias("o_cust"),
    F.min("order_ts").alias("order_ts"),
    F.countDistinct("order_ts").alias("n_ts"),
    F.count("*").alias("lines"),
    F.sort_array(F.collect_list("product_id")).alias("o_products"),
    F.first("affected").alias("affected"),
)
ev_lvl = pe.groupBy("order_id").agg(
    F.min("event_ts").alias("ev_ts"),
    F.max("event_ts").alias("ev_ts_max"),
    F.countDistinct("customer_id").alias("n_ev_cust"),
    F.first("customer_id").alias("e_cust"),
    F.count("*").alias("events"),
    F.sort_array(F.collect_list("product_id")).alias("e_products"),
    F.collect_set("device").alias("devices"),
    F.collect_set("session_id").alias("sessions"),
    F.first("app_version", True).alias("app_version"),
)
pair = (
    ord_lvl.join(ev_lvl, "order_id")
    .withColumn("gap_min", (F.unix_timestamp("order_ts") - F.unix_timestamp("ev_ts")) / 60)
    .cache()
)
show(
    "T1 is it the same purchase? order vs its purchase events (per channel and period)",
    pair.groupBy("channel", "affected")
    .agg(
        F.count("*").alias("orders"),
        F.sum((F.col("o_cust") == F.col("e_cust")).cast("int")).alias("same_customer"),
        F.sum((F.col("o_products") == F.col("e_products")).cast("int")).alias("same_products_and_lines"),
        F.sum((F.col("lines") == F.col("events")).cast("int")).alias("one_event_per_line"),
        F.sum((F.col("n_ts") == 1).cast("int")).alias("single_order_ts"),
        F.sum((F.unix_timestamp("ev_ts_max") == F.unix_timestamp("ev_ts")).cast("int")).alias("events_same_second"),
        F.min("gap_min").alias("min_gap"),
        F.max("gap_min").alias("max_gap"),
    )
    .orderBy("channel", "affected"),
)
show(
    "T2 representative orders: app inside the period, app outside, web inside",
    pair.withColumn(
        "grp",
        F.when((F.col("channel") == "app") & F.col("affected"), "app, affected period")
        .when(F.col("channel") == "app", "app, other months")
        .when(F.col("channel") == "web", "web")
        .otherwise("whatsapp"),
    )
    .withColumn("k", F.row_number().over(Window.partitionBy("grp").orderBy(F.xxhash64("order_id"))))
    .where("k <= 3 and grp != 'whatsapp'")
    .select(
        "grp",
        "order_id",
        "o_cust",
        "e_cust",
        "o_products",
        "e_products",
        "ev_ts",
        "order_ts",
        F.round("gap_min", 1).alias("gap_min"),
        "devices",
    )
    .orderBy("grp", "order_id"),
)
show(
    "T3 gap distribution in seconds (is it an exact whole-hour offset plus the usual delay?)",
    pair.groupBy("channel", "affected")
    .agg(
        F.expr(
            "percentile_approx((unix_timestamp(order_ts) - unix_timestamp(ev_ts)) - case when affected then 3600 else 0 end, array(0.0, 0.5, 1.0))"
        ).alias("delay_s_min_med_max_after_removing_1h")
    )
    .orderBy("channel", "affected"),
)
show(
    "T4 devices recorded on purchase events, by order channel",
    pair.select("channel", F.explode("devices").alias("device"))
    .groupBy("channel", "device")
    .count()
    .orderBy("channel", "device"),
)
show(
    "T5 offset through winter and summer (rules out a clock that follows UK/EU daylight saving)",
    pair.where("channel = 'app'")
    .groupBy(F.date_format("order_ts", "yyyy-MM").alias("m"))
    .agg(
        F.count("*").alias("app_orders"), F.round(F.expr("percentile_approx(gap_min, 0.5)"), 1).alias("median_gap_min")
    )
    .orderBy("m"),
    30,
)
show(
    "T6 switch-on / switch-off bounds: last unshifted and first shifted app orders, and vice versa",
    pair.where("channel = 'app'")
    .withColumn("shifted", F.col("gap_min") > 30)
    .groupBy("shifted")
    .agg(F.min("order_ts").alias("first_order_ts"), F.max("order_ts").alias("last_order_ts")),
)
bounds = pair.where("channel = 'app'").withColumn("shifted", F.col("gap_min") > 30)
show(
    "T7 app orders closest to the switch-on (around 2025-03-01)",
    bounds.where("ev_ts between '2025-02-28 18:00' and '2025-03-01 12:00'")
    .select("order_id", "ev_ts", "order_ts", F.round("gap_min", 1).alias("gap_min"))
    .orderBy("ev_ts"),
    12,
)
show(
    "T8 app orders closest to the switch-off (around 2026-05-01)",
    bounds.where("ev_ts between '2026-04-30 18:00' and '2026-05-01 12:00'")
    .select("order_id", "ev_ts", "order_ts", F.round("gap_min", 1).alias("gap_min"))
    .orderBy("ev_ts"),
    12,
)
show(
    "T9 app_version on purchase events of app orders (new layout only, from 2025-07-14)",
    pair.where("channel = 'app' and app_version is not null")
    .groupBy("app_version", (F.col("gap_min") > 30).alias("shifted"))
    .agg(F.count("*").alias("orders"), F.min("ev_ts").alias("first"), F.max("ev_ts").alias("last"))
    .orderBy("first"),
)

# effect on promotions
op = orders.where("promo_code is not null").join(
    pr.select("promo_code", F.col("category").alias("p_cat"), "hero_id", "pct", "starts", "ends"), "promo_code"
)
inw = lambda c: (F.col(c) >= F.col("starts")) & (F.col(c) < F.col("ends"))
show(
    "T10 promo-coded lines inside their window: recorded time vs simulated corrected time, by channel",
    op.groupBy("channel")
    .agg(
        F.count("*").alias("coded_lines"),
        F.sum(inw("order_ts").cast("int")).alias("in_window_recorded"),
        F.sum(inw("order_ts_sim").cast("int")).alias("in_window_corrected"),
    )
    .orderBy("channel"),
)
show(
    "T11 FS2603A Finance-corrected lines: recorded vs corrected time against the window",
    op.where("promo_code = 'FS2603A' and channel = 'app'")
    .select(
        "order_id",
        "line_no",
        "starts",
        "ends",
        "order_ts",
        "order_ts_sim",
        inw("order_ts").alias("in_win_recorded"),
        inw("order_ts_sim").alias("in_win_corrected"),
        "discount_ghs",
    )
    .orderBy("order_ts"),
    6,
)
# effect on month boundaries
mv = orders.where(F.date_format("order_ts", "yyyy-MM") != F.date_format("order_ts_sim", "yyyy-MM"))
show(
    "T12 order lines whose month changes under the correction",
    mv.agg(F.count("*").alias("lines"), F.countDistinct("order_id").alias("orders"), F.sum("net").alias("net_ghs")),
)
show(
    "T13 sample lines that move month",
    mv.select("order_id", "line_no", "channel", "order_ts", "order_ts_sim", "net", "export_date").orderBy("order_ts"),
    6,
)
mon_r = orders.groupBy(F.date_format("order_ts", "yyyy-MM").alias("m")).agg(
    F.count("*").alias("lines_recorded"), F.sum("net").alias("net_recorded")
)
mon_c = orders.groupBy(F.date_format("order_ts_sim", "yyyy-MM").alias("m")).agg(
    F.count("*").alias("lines_corrected"), F.sum("net").alias("net_corrected")
)
show(
    "T14 monthly totals recorded vs corrected (months that change)",
    mon_r.join(mon_c, "m", "full")
    .withColumn("delta_lines", F.col("lines_corrected") - F.col("lines_recorded"))
    .withColumn("delta_net", F.col("net_corrected") - F.col("net_recorded"))
    .where("delta_lines != 0")
    .orderBy("m"),
    30,
)
show(
    "T15 export file vs order month: lines whose corrected month differs from the month their export covers",
    orders.where("export_date != '2026-01-05'")
    .withColumn("export_covers", F.date_format(F.add_months(F.to_date("export_date"), -1), "yyyy-MM"))
    .groupBy(
        (F.date_format("order_ts", "yyyy-MM") != F.col("export_covers")).alias("recorded_month_differs"),
        (F.date_format("order_ts_sim", "yyyy-MM") != F.col("export_covers")).alias("corrected_month_differs"),
    )
    .count(),
)

# =============== R: revenue arithmetic ===============
show(
    "R1 is discount_ghs per line or per unit? promo lines with quantity >= 2",
    op.where("quantity >= 2 and discount_ghs > 0")
    .groupBy(
        F.when(
            F.abs(F.col("discount_ghs") - F.round(F.col("unit_price_ghs") * F.col("quantity") * F.col("pct") / 100, 2))
            <= 0.01,
            "= qty x unit x pct (LINE total)",
        )
        .when(
            F.abs(F.col("discount_ghs") - F.round(F.col("unit_price_ghs") * F.col("pct") / 100, 2)) <= 0.01,
            "= unit x pct (PER UNIT)",
        )
        .otherwise("neither")
        .alias("interpretation")
    )
    .count(),
)
show(
    "R2 worked examples (promo, qty 1 and qty >= 2; non-promo; free gift)",
    orders.join(pr.select("promo_code", "pct"), "promo_code", "left")
    .withColumn(
        "kind",
        F.when(F.col("promo_code") == "FREEGIFT", "free gift")
        .when(F.col("promo_code").isNull(), "no promo")
        .when(F.col("quantity") >= 2, "promo, qty>=2")
        .otherwise("promo, qty 1"),
    )
    .withColumn("k", F.row_number().over(Window.partitionBy("kind").orderBy(F.xxhash64("order_id", "line_no"))))
    .where("k <= 2")
    .select(
        "kind", "order_id", "line_no", "quantity", "unit_price_ghs", "promo_code", "pct", "gross", "discount_ghs", "net"
    )
    .orderBy("kind"),
)
cd = cr.dropDuplicates(["order_id", "line_no"])
corr_lines = orders.join(cd.select("order_id", "line_no", "corr", "reason"), ["order_id", "line_no"])
show(
    "R3 worked correction examples: original kept, corrected alongside",
    corr_lines.where("quantity >= 2 or order_id = 'KK-1039373'")
    .select(
        "order_id",
        "line_no",
        "quantity",
        "unit_price_ghs",
        "gross",
        F.col("discount_ghs").alias("discount_original"),
        F.col("corr").alias("discount_corrected"),
        "net",
        (F.col("gross") - F.col("corr")).alias("net_corrected"),
        "status",
    )
    .orderBy("order_id", "line_no"),
    8,
)

# =============== S: order statuses ===============
oc = (
    orders.join(cd.select("order_id", "line_no", "corr"), ["order_id", "line_no"], "left")
    .withColumn("disc_c", F.coalesce("corr", "discount_ghs"))
    .withColumn("net_c", F.col("gross") - F.col("disc_c"))
)
show(
    "S1 money by status (latest copy): gross, discount, net, net after Finance corrections",
    oc.groupBy("status")
    .agg(
        F.count("*").alias("lines"),
        F.countDistinct("order_id").alias("orders"),
        F.sum("gross").alias("gross_ghs"),
        F.sum("discount_ghs").alias("discount_ghs"),
        F.sum("net").alias("net_ghs"),
        F.sum("net_c").alias("net_corrected_ghs"),
    )
    .orderBy(F.desc("lines")),
)
tot = oc.agg(F.sum("net_c")).first()[0]
for label, cond in [
    ("delivered only", "status = 'delivered'"),
    ("delivered + pending", "status in ('delivered','pending')"),
    ("all except cancelled", "status != 'cancelled'"),
    ("all statuses (order value)", "true"),
]:
    v = oc.where(cond).agg(F.sum("net_c")).first()[0]
    print(f"S2 rule '{label}': net corrected {v} GHS = {round(float(v) / float(tot) * 100, 1)}% of all order value")
show(
    "S3 status mix by order month (latest copy): is 'pending' just orders not yet finished at export time?",
    oc.groupBy(F.date_format("order_ts", "yyyy-MM").alias("m"))
    .pivot("status", ["delivered", "pending", "cancelled", "returned"])
    .count()
    .orderBy("m"),
    30,
)
show(
    "S4 pending lines by age at export (days between order and export)",
    oc.where("status = 'pending'")
    .groupBy(
        F.when(F.datediff(F.to_date("exported_at"), F.to_date("order_ts")) <= 7, "<= 7 days")
        .when(F.datediff(F.to_date("exported_at"), F.to_date("order_ts")) <= 14, "8-14 days")
        .when(F.datediff(F.to_date("exported_at"), F.to_date("order_ts")) <= 31, "15-31 days")
        .otherwise("> 31 days")
        .alias("age_at_export")
    )
    .count()
    .orderBy("age_at_export"),
)
show(
    "S5 orders whose lines have mixed statuses",
    oc.groupBy("order_id").agg(F.countDistinct("status").alias("n")).groupBy("n").count().orderBy("n"),
)

# =============== A: promotion attribution ===============
opc = orders.withColumnRenamed("promo_code", "line_code").join(
    prod.select("product_id", F.col("category").alias("prod_cat")), "product_id"
)
pw = pr.select("promo_code", F.col("category").alias("p_cat"), "hero_id", "starts", "ends")


def eligible(tcol):
    return opc.join(
        pw,
        ((F.col("p_cat") == F.col("prod_cat")) | (F.col("p_cat") == "ALL"))
        & (F.col(tcol) >= F.col("starts"))
        & (F.col(tcol) < F.col("ends")),
    )


for label, tcol in (("recorded time", "order_ts"), ("simulated corrected time", "order_ts_sim")):
    el = eligible(tcol)
    show(
        f"A1 eligible lines (product in promo category, inside window) using {label}: carries the code / no code / other code",
        el.groupBy(
            F.when(F.col("line_code") == F.col("promo_code"), "1 carries this code")
            .when(F.col("line_code").isNull(), "2 no code")
            .otherwise("3 other code")
            .alias("group")
        )
        .agg(
            F.count("*").alias("lines"),
            F.sum("gross").alias("gross_ghs"),
            F.sum("discount_ghs").alias("discount_ghs"),
            F.sum("net").alias("net_ghs"),
        )
        .orderBy("group"),
    )
coded = orders.where("promo_code is not null and promo_code != 'FREEGIFT'").join(pw, "promo_code")
show(
    "A2 all coded lines: inside vs outside window, recorded vs corrected time",
    coded.groupBy(
        ((F.col("order_ts") >= F.col("starts")) & (F.col("order_ts") < F.col("ends"))).alias("in_window_recorded"),
        ((F.col("order_ts_sim") >= F.col("starts")) & (F.col("order_ts_sim") < F.col("ends"))).alias(
            "in_window_corrected"
        ),
    ).agg(F.count("*").alias("lines"), F.sum("net").alias("net_ghs")),
)
elc = eligible("order_ts_sim")
show(
    "A3 eligible lines WITHOUT code (corrected time): discount recorded? channel? hero?",
    elc.where("line_code is null")
    .groupBy(
        "channel",
        (F.col("discount_ghs") > 0).alias("discounted"),
        (F.col("product_id") == F.col("hero_id")).alias("is_hero"),
    )
    .count()
    .orderBy("channel"),
)
nc = elc.where("line_code is null").select("order_id", "product_id", "unit_price_ghs", "promo_code")
show(
    "A4 eligible-no-code lines: what price did the clickstream purchase event show?",
    nc.join(pe.select("order_id", "product_id", F.col("price_ghs").alias("ev_price")), ["order_id", "product_id"])
    .groupBy(
        F.when(F.col("ev_price") == F.col("unit_price_ghs"), "event = full price")
        .when(F.col("ev_price") < F.col("unit_price_ghs"), "event shows lower price")
        .otherwise("event higher")
        .alias("ev")
    )
    .count(),
)
show(
    "A5 coded lines by promotion type and hero/non-hero (corrected time, in window)",
    coded.where((F.col("order_ts_sim") >= F.col("starts")) & (F.col("order_ts_sim") < F.col("ends")))
    .groupBy(
        F.when(F.col("p_cat") == "ALL", "store-wide (ALL)").otherwise("category flash sale").alias("type"),
        (F.col("product_id") == F.col("hero_id")).alias("is_hero"),
    )
    .agg(F.count("*").alias("lines"), F.countDistinct("product_id").alias("products"), F.sum("net").alias("net_ghs"))
    .orderBy("type", "is_hero"),
)

# =============== E: exports and corrections ===============
hist = (
    orders_all.groupBy("order_id", "line_no")
    .agg(F.count("*").alias("copies"), F.sort_array(F.collect_list(F.struct("exported_at", "status"))).alias("history"))
    .where("copies > 1")
)
order_rank = F.create_map(
    *[
        x
        for kv in [("pending", 1), ("delivered", 2), ("cancelled", 2), ("returned", 3)]
        for x in (F.lit(kv[0]), F.lit(kv[1]))
    ]
)
show(
    "E1 status history of re-exported lines (earlier -> later): any backwards moves?",
    hist.select(F.col("history")[0]["status"].alias("earlier"), F.col("history")[1]["status"].alias("later"))
    .groupBy("earlier", "later")
    .count()
    .orderBy(F.desc("count")),
)
show(
    "E2 re-export completeness: share of the original export's lines present in the re-export",
    orders_all.where("export_date = '2025-12-02'")
    .select("order_id", "line_no")
    .join(
        orders_all.where("export_date = '2026-01-05'")
        .select("order_id", "line_no")
        .withColumn("in_reexport", F.lit(1)),
        ["order_id", "line_no"],
        "left",
    )
    .agg(F.count("*").alias("original_lines"), F.sum(F.coalesce("in_reexport", F.lit(0))).alias("in_reexport")),
)
show(
    "E3 net value of re-exported month under each rule (Nov 2025 lines)",
    orders_all.where("export_date in ('2025-12-02','2026-01-05')")
    .groupBy("export_date")
    .agg(
        F.count("*").alias("lines"),
        F.sum(
            F.when(F.col("status") == "delivered", F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs"))
        ).alias("delivered_net_ghs"),
        F.sum(F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")).alias("all_status_net_ghs"),
    )
    .orderBy("export_date"),
)
unm = cr.join(orders.select("order_id", "line_no"), ["order_id", "line_no"], "left_anti")
show(
    "E4 quarantined corrections (kept, not applied, not counted as discount)",
    unm.select("order_id", "line_no", "correct_discount_ghs", "reason", "raised_on"),
)
# =============== T16-T17: reconcile 23 month-moving lines vs 22 export-file matches ===============
mv_keys = mv.select("order_id", "line_no", "order_ts_sim")  # order_ts comes from each export copy
copies = orders_all.join(mv_keys, ["order_id", "line_no"]).withColumn(
    "export_covers", F.date_format(F.add_months(F.to_date("export_date"), -1), "yyyy-MM")
)
show(
    "T16 every export copy of the 23 lines that move month: which file holds them, and which month does that file cover?",
    copies.select(
        "order_id",
        "line_no",
        "order_ts",
        "order_ts_sim",
        "export_date",
        "export_covers",
        (F.date_format("order_ts_sim", "yyyy-MM") == F.col("export_covers")).alias("corrected_month_matches_file"),
        (F.date_format("order_ts", "yyyy-MM") == F.col("export_covers")).alias("recorded_month_matches_file"),
    ).orderBy("order_ts", "export_date"),
    40,
)
show(
    "T17 summary per line: copies, and whether ANY regular (non-re-export) copy matches the corrected month",
    copies.groupBy("order_id", "line_no")
    .agg(
        F.count("*").alias("copies"),
        F.sort_array(F.collect_set("export_date")).alias("exports"),
        F.max(
            F.when(
                F.col("export_date") != "2026-01-05",
                (F.date_format("order_ts_sim", "yyyy-MM") == F.col("export_covers")).cast("int"),
            )
        ).alias("regular_copy_matches_corrected"),
    )
    .groupBy("copies", "exports", "regular_copy_matches_corrected")
    .count()
    .orderBy("exports"),
    40,
)
spark.stop()
