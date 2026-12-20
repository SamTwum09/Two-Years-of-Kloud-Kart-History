"""Kloud Kart Module 5A: the known raw-file formats and the curated table columns, written down explicitly.

Every format here was OBSERVED, not assumed:
- Parquet column names and physical types: footer read of all 9,226 dev files on 2026-12-14, matching
  E-08 and E-09 (labels used in the `evidence` fields below; all files are in work/evidence/):
    E-08 = the dev generation inventory and checksum list (raw_dev_sha256.txt),
    E-09 = profile_dev_output.txt (sections O and F), E-10 = profile_reference_dev_output.txt (sections P, M, C).
- CSV headers and value formats: E-10 (profile_reference_dev_output.txt, sections M1-M3, C1-C5).
- Value rules: E-09 F4 (event_type vocabulary per layout), E-09 O3a/O3d (customer_id text form),
  E-10 P1 (no nulls in products), M1/M2 and C1/C2 (no empty or unparseable CSV values).

Each variant is defined ONCE as (column, logical type). The gate compares files against the
physical types derived from it; later jobs read with the Spark schema derived from it.
No schema is ever inferred or merged from the data.
"""

from dataclasses import dataclass, field

# logical type -> physical type string as pyarrow reports it in a Parquet footer
ARROW_TYPE = {
    "string": "string",
    "int32": "int32",
    "int64": "int64",
    "double": "double",
    "decimal(12,2)": "decimal128(12, 2)",
    "date": "date32[day]",
    "timestamp_utc": "timestamp[us, tz=UTC]",  # instant in UTC (new clickstream)
    "timestamp_ntz": "timestamp[us]",  # wall-clock time, no zone (legacy clickstream, orders)
}


@dataclass(frozen=True)
class Variant:
    name: str
    source: str  # clickstream | orders | products | promotions | corrections
    fmt: str  # parquet | csv
    location: str  # regex on the path relative to the dataset root
    columns: tuple  # ((name, logical type), ...) in file order
    evidence: str
    value_rules: tuple = field(default=())  # ((column, rule, argument), ...); see check_raw_schemas.py


LEGACY_EVENT_TYPES = ("page_view", "cart_add", "purchase", "search", "wishlist")  # E-09 F4
NEW_EVENT_TYPES = ("view", "add_to_cart", "purchase", "search", "wishlist")  # E-09 F4

VARIANTS = (
    Variant(
        name="clickstream_legacy",
        source="clickstream",
        fmt="parquet",
        location=r"^clickstream/year=(?P<year>\d{4})/month=(?P<month>\d{2})/[^/]+\.parquet$",
        columns=(
            ("event_id", "string"),
            ("session_id", "string"),
            ("customer_id", "int64"),
            ("product_id", "int32"),
            ("event_type", "string"),
            ("event_ts", "timestamp_ntz"),
            ("price_ghs", "double"),
            ("device", "string"),
            ("city", "string"),
            ("referrer", "string"),
            ("order_id", "string"),
        ),
        evidence="E-08 obs. 1; E-09 O1 (10 monthly files, 2024-10 to 2025-07; price in cedis, naive timestamps)",
        value_rules=(("event_type", "in_set", LEGACY_EVENT_TYPES),),
    ),
    Variant(
        name="clickstream_new",
        source="clickstream",
        fmt="parquet",
        location=r"^clickstream/ingest_date=(?P<ingest_date>\d{4}-\d{2}-\d{2})/[^/]+\.parquet$",
        columns=(
            ("event_id", "string"),
            ("session_id", "string"),
            ("customer_id", "int64"),
            ("product_id", "int32"),
            ("event_type", "string"),
            ("event_ts", "timestamp_utc"),
            ("price_pesewas", "int64"),
            ("device", "string"),
            ("city", "string"),
            ("referrer", "string"),
            ("order_id", "string"),
            ("app_version", "string"),
        ),
        evidence="E-08 obs. 1; E-09 O1/O2 (9,188 files from 2025-07-14; price in pesewas, UTC timestamps, app_version added)",
        value_rules=(("event_type", "in_set", NEW_EVENT_TYPES),),
    ),
    Variant(
        name="orders_v1",
        source="orders",
        fmt="parquet",
        location=r"^orders/export_date=(?P<export_date>\d{4}-\d{2}-\d{2})/[^/]+\.parquet$",
        columns=(
            ("order_id", "string"),
            ("line_no", "int32"),
            ("customer_id", "int64"),
            ("product_id", "int32"),
            ("quantity", "int32"),
            ("unit_price_ghs", "decimal(12,2)"),
            ("discount_ghs", "decimal(12,2)"),
            ("promo_code", "string"),
            ("order_ts", "timestamp_ntz"),
            ("channel", "string"),
            ("city", "string"),
            ("status", "string"),
            ("exported_at", "timestamp_ntz"),
        ),
        evidence="E-08 obs. 3; E-09 O3 / F-05 (exports up to 2025-07-02: customer_id is a number)",
    ),
    Variant(
        name="orders_v2",
        source="orders",
        fmt="parquet",
        location=r"^orders/export_date=(?P<export_date>\d{4}-\d{2}-\d{2})/[^/]+\.parquet$",
        columns=(
            ("order_id", "string"),
            ("line_no", "int32"),
            ("customer_id", "string"),
            ("product_id", "int32"),
            ("quantity", "int32"),
            ("unit_price_ghs", "decimal(12,2)"),
            ("discount_ghs", "decimal(12,2)"),
            ("promo_code", "string"),
            ("order_ts", "timestamp_ntz"),
            ("channel", "string"),
            ("city", "string"),
            ("status", "string"),
            ("exported_at", "timestamp_ntz"),
        ),
        evidence="E-08 obs. 3; E-09 O3a/O3d / F-05 (exports from 2025-08-02: customer_id is text 'C' + digits, all normalisable)",
        value_rules=(("customer_id", "regex", r"^C[0-9]+$"),),
    ),
    Variant(
        name="products",
        source="products",
        fmt="parquet",
        location=r"^reference/products\.parquet$",
        columns=(
            ("product_id", "int32"),
            ("product_name", "string"),
            ("category", "string"),
            ("subcategory", "string"),
            ("brand", "string"),
            ("list_price_ghs", "decimal(12,2)"),
            ("launched_on", "date"),
        ),
        evidence="E-08; E-10 P1 (1,200 rows, no nulls in any column)",
        value_rules=tuple(
            (c, "not_null", None)
            for c in ("product_id", "product_name", "category", "subcategory", "brand", "list_price_ghs", "launched_on")
        ),
    ),
    Variant(
        name="promotions",
        source="promotions",
        fmt="csv",
        location=r"^reference/promotions\.csv$",
        columns=(
            ("promo_code", "string"),
            ("promo_name", "string"),
            ("category", "string"),
            ("hero_product_id", "string"),
            ("discount_pct", "string"),
            ("starts_at_local", "string"),
            ("ends_at_local", "string"),
        ),
        evidence="E-08; E-10 M1 (no empty values), M2 (all values parse), M7 (format examples)",
        value_rules=tuple(
            (c, "not_empty", None)
            for c in (
                "promo_code",
                "promo_name",
                "category",
                "hero_product_id",
                "discount_pct",
                "starts_at_local",
                "ends_at_local",
            )
        )
        + (
            ("hero_product_id", "int", None),
            ("discount_pct", "int", None),
            ("starts_at_local", "datetime", "%Y-%m-%d %H:%M"),
            ("ends_at_local", "datetime", "%Y-%m-%d %H:%M"),
        ),
    ),
    Variant(
        name="corrections",
        source="corrections",
        fmt="csv",
        location=r"^corrections/finance_corrections\.csv$",
        columns=(
            ("order_id", "string"),
            ("line_no", "string"),
            ("correct_discount_ghs", "string"),
            ("reason", "string"),
            ("raised_on", "string"),
        ),
        evidence="E-08; E-10 C1 (no empty values), C2 (all values parse), C4 (dates)",
        value_rules=tuple(
            (c, "not_empty", None) for c in ("order_id", "line_no", "correct_discount_ghs", "reason", "raised_on")
        )
        + (("line_no", "int", None), ("correct_discount_ghs", "decimal", (12, 2)), ("raised_on", "date", "%Y-%m-%d")),
    ),
)

BY_NAME = {v.name: v for v in VARIANTS}
REQUIRED_SOURCES = ("clickstream", "orders", "products", "promotions", "corrections")


def arrow_columns(variant: Variant) -> dict:
    """{column: physical type string} expected in a Parquet footer."""
    return {name: ARROW_TYPE[t] for name, t in variant.columns}


# ------------------------------------------------------------------ curated Iceberg tables
# Declared once here: the pipeline creates each table with this schema and STOPS if an existing table differs
# (a deliberate change, e.g. the mid-lab one, updates this declaration first). Types are Spark SQL type names
# as `DataType.simpleString()` prints them. Design: data_findings.md (F-01, F-04, F-05, F-06).
CURATED = {
    "products": (
        ("product_id", "int"),
        ("product_name", "string"),
        ("category", "string"),
        ("subcategory", "string"),
        ("brand", "string"),
        ("list_price_ghs", "decimal(12,2)"),
        ("launched_on", "date"),
        ("src_file", "string"),
        ("_run_id", "string"),
    ),
    "promotions": (
        ("promo_code", "string"),
        ("promo_name", "string"),
        ("category_raw", "string"),
        ("scope", "string"),
        ("scope_category", "string"),
        ("hero_product_id", "int"),
        ("discount_pct", "decimal(5,2)"),
        ("starts_at_local", "string"),
        ("ends_at_local", "string"),
        ("starts_at_utc", "timestamp"),
        ("ends_at_utc", "timestamp"),
        ("src_file", "string"),
        ("_run_id", "string"),
    ),
    "correction_list": (
        ("order_id", "string"),
        ("line_no_raw", "string"),
        ("line_no", "int"),
        ("correct_discount_ghs_raw", "string"),
        ("correct_discount_ghs", "decimal(12,2)"),
        ("reason", "string"),
        ("raised_on_raw", "string"),
        ("raised_on", "date"),
        ("parse_status", "string"),
        ("row_fingerprint", "string"),
        ("occurrence", "int"),
        ("duplicate_status", "string"),
        ("match_status", "string"),  # null until Phase 6 applies the corrections by MERGE (applied / unmatched)
        ("src_file", "string"),
        ("_run_id", "string"),
    ),
    # one row per unique shopper event; partitioned by months(event_ts) (starting layout).
    "events": (
        ("event_id", "string"),
        ("session_id", "string"),
        ("customer_id", "bigint"),
        ("product_id", "int"),
        ("category", "string"),
        ("event_type", "string"),
        ("event_type_raw", "string"),
        ("event_ts", "timestamp"),
        ("price_ghs", "decimal(12,2)"),
        ("price_raw", "decimal(14,2)"),
        ("price_raw_unit", "string"),
        ("device", "string"),
        ("city", "string"),
        ("referrer", "string"),
        ("order_id", "string"),
        ("app_version", "string"),
        ("source_layout", "string"),
        ("src_file", "string"),
        ("_run_id", "string"),
    ),
    # every copy of every order line, from every export file (history).
    "order_line_exports": (
        ("order_id", "string"),
        ("line_no", "int"),
        ("export_date", "date"),
        ("exported_at", "timestamp"),
        ("customer_id_raw", "string"),
        ("customer_id", "bigint"),
        ("product_id", "int"),
        ("quantity", "int"),
        ("unit_price_ghs", "decimal(12,2)"),
        ("discount_ghs", "decimal(12,2)"),
        ("promo_code", "string"),
        ("channel", "string"),
        ("city", "string"),
        ("status", "string"),
        ("order_ts", "timestamp"),
        ("order_ts_utc", "timestamp"),
        ("clock_corrected", "boolean"),
        ("src_file", "string"),
        ("_run_id", "string"),
    ),
    # the latest copy of each (order_id, line_no). Finance's corrections are NOT applied
    # here: discount_ghs = discount_ghs_original, is_corrected = false, corrected_on empty until Phase 6's MERGE.
    "order_lines": (
        ("order_id", "string"),
        ("line_no", "int"),
        ("export_date", "date"),
        ("exported_at", "timestamp"),
        ("customer_id_raw", "string"),
        ("customer_id", "bigint"),
        ("product_id", "int"),
        ("quantity", "int"),
        ("unit_price_ghs", "decimal(12,2)"),
        ("promo_code", "string"),
        ("channel", "string"),
        ("city", "string"),
        ("status", "string"),
        ("order_ts", "timestamp"),
        ("order_ts_utc", "timestamp"),
        ("clock_corrected", "boolean"),
        ("export_copies", "int"),
        ("status_first_exported", "string"),
        ("gross_ghs", "decimal(14,2)"),
        ("discount_ghs_original", "decimal(12,2)"),
        ("discount_ghs", "decimal(12,2)"),
        ("net_ghs", "decimal(14,2)"),
        ("is_corrected", "boolean"),
        ("corrected_on", "date"),
        ("correction_reason", "string"),  # Finance's reason (mid-lab change, 2026-12-16), set by the corrections MERGE
        ("category", "string"),
        ("src_file", "string"),
        ("_run_id", "string"),
    ),
    # Reconciliation log (ADR-002; data_findings.md): append only. One row per term of one equation in one run.
    # stage: raw / curated / history / rejected / superseded (terms of the equation) or flagged (informational only).
    "reconciliation_log": (
        ("run_id", "string"),
        ("scope", "string"),
        ("source", "string"),
        ("equation", "string"),
        ("stage", "string"),
        ("reason_code", "string"),
        ("rows", "bigint"),
        ("balanced", "boolean"),
        ("recorded_at", "timestamp"),
    ),
    # append-only run events, never updated (ADR-002, rules K1 and K2).
    "pipeline_runs": (
        ("run_id", "string"),
        ("event", "string"),
        ("event_at", "timestamp"),
        ("written_by", "string"),
        ("stage", "string"),
        ("mode", "string"),
        ("month", "string"),
        ("dataset", "string"),
        ("namespace", "string"),
        ("exit_code", "int"),
        ("outcome", "string"),
        ("rules", "string"),
        ("raw_manifest_sha256", "string"),
        ("gate", "string"),
        ("snapshot_ids", "string"),
    ),
    # one row per raw row that did not reach its curated table.
    # Each stage replaces only its own `source` rows (events: source = 'clickstream').
    # Promotion performance (ADR-003): one row per promotion; Q13/Q16/Q17 working assumptions as headlines, the
    # alternatives as columns; baseline averages and lifts only with config.BASELINE_DAYS days; no profit column (no cost data)
    "promotion_performance": (
        ("promo_code", "string"),
        ("promo_name", "string"),
        ("scope", "string"),
        ("scope_category", "string"),
        ("hero_product_id", "int"),
        ("discount_pct", "decimal(5,2)"),
        ("starts_at_utc", "timestamp"),
        ("ends_at_utc", "timestamp"),
        ("window_hours", "int"),
        ("views", "bigint"),
        ("add_to_carts", "bigint"),
        ("purchases", "bigint"),
        ("view_to_purchase", "decimal(9,4)"),
        ("promo_orders", "bigint"),
        ("promo_lines", "bigint"),
        ("promo_gross_ghs", "decimal(16,2)"),
        ("promo_discount_ghs", "decimal(16,2)"),
        ("promo_net_ghs", "decimal(16,2)"),
        ("promo_net_delivered_ghs", "decimal(16,2)"),
        ("promo_net_pending_ghs", "decimal(16,2)"),
        ("promo_net_cancelled_ghs", "decimal(16,2)"),
        ("promo_net_returned_ghs", "decimal(16,2)"),
        ("promo_net_hero_ghs", "decimal(16,2)"),
        ("window_orders", "bigint"),
        ("window_net_ghs", "decimal(16,2)"),
        ("window_net_delivered_ghs", "decimal(16,2)"),
        ("eligible_uncoded_net_ghs", "decimal(16,2)"),
        ("baseline_dates", "array<date>"),
        ("baseline_days", "int"),
        ("baseline_quality", "string"),
        ("base_views", "decimal(16,2)"),
        ("base_add_to_carts", "decimal(16,2)"),
        ("base_purchases", "decimal(16,2)"),
        ("base_orders", "decimal(16,2)"),
        ("base_net_ghs", "decimal(16,2)"),
        ("base_net_delivered_ghs", "decimal(16,2)"),
        ("lift_views", "decimal(16,2)"),
        ("lift_views_pct", "decimal(9,2)"),
        ("lift_add_to_carts", "decimal(16,2)"),
        ("lift_add_to_carts_pct", "decimal(9,2)"),
        ("lift_purchases", "decimal(16,2)"),
        ("lift_purchases_pct", "decimal(9,2)"),
        ("lift_orders", "decimal(16,2)"),
        ("lift_orders_pct", "decimal(9,2)"),
        ("lift_net_ghs", "decimal(16,2)"),
        ("lift_net_pct", "decimal(9,2)"),
        ("lift_net_delivered_ghs", "decimal(16,2)"),
        ("lift_net_delivered_pct", "decimal(9,2)"),
        ("revenue_rule", "string"),
        ("attribution_rule", "string"),
        ("scope_rule", "string"),
        ("baseline_rule", "string"),
        ("_run_id", "string"),
    ),
    "rejected_rows": (
        ("run_id", "string"),
        ("source", "string"),
        ("src_file", "string"),
        ("src_row_index", "bigint"),
        ("business_key", "string"),
        ("period_month", "string"),
        ("reason_code", "string"),
        ("disposition", "string"),
        ("raw_payload", "string"),
    ),
}


def curated_ddl(table: str) -> str:
    """Column list for CREATE TABLE, e.g. 'product_id int, product_name string, ...'."""
    return ", ".join(f"`{c}` {t}" for c, t in CURATED[table])


def spark_schema(variant: Variant):
    """Explicit Spark schema for reading this variant (CSV columns stay strings; parsing is a later step)."""
    from pyspark.sql import types as T  # imported here so the gate runs without Spark

    spark_type = {
        "string": T.StringType(),
        "int32": T.IntegerType(),
        "int64": T.LongType(),
        "double": T.DoubleType(),
        "decimal(12,2)": T.DecimalType(12, 2),
        "date": T.DateType(),
        "timestamp_utc": T.TimestampType(),
        "timestamp_ntz": T.TimestampNTZType(),
    }
    return T.StructType([T.StructField(n, spark_type[t], True) for n, t in variant.columns])
