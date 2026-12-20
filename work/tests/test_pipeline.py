"""Tests for the pipeline.

First the small rules that need no Spark: month boundaries, raw values and columns, how a dead run is classified and
the dataset guard. Then the transforms themselves, run by the pipeline's own functions on a few hand-made raw rows:
duplicates, the app clock correction, latest-copy-wins, Finance's corrections and the promotion baseline and lift.
Their Iceberg tables live in a temporary catalog under /tmp, so the curated tables are never touched.

Run inside the spark container (with spark-submit: plain python there cannot import pyspark):
    docker compose exec spark spark-submit /home/jovyan/work/tests/test_pipeline.py -v
"""

import contextlib
import datetime as dt
import io
import json
import os
import re
import shutil
import sys
import tempfile
import unittest
import warnings
from decimal import Decimal
from pathlib import Path
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))

import check_raw_schemas as gate  # noqa: E402
import launch  # noqa: E402
import pipeline  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
from kk import config, schemas  # noqa: E402
from kk.spark import current_snapshot, pin_published_run, published_versions, replace_table  # noqa: E402


class MonthBoundaries(unittest.TestCase):
    def test_window_is_half_open_and_rolls_over_the_year(self):
        self.assertEqual(pipeline.month_window("2025-12"), (dt.date(2025, 12, 1), dt.date(2026, 1, 1)))
        self.assertEqual(pipeline.month_window("2026-01"), (dt.date(2026, 1, 1), dt.date(2026, 2, 1)))

    def test_predicate_excludes_the_first_instant_of_the_next_month(self):
        self.assertEqual(
            pipeline.month_sql("event_ts", "2025-02"),
            "event_ts >= TIMESTAMP '2025-02-01 00:00:00' AND event_ts < TIMESTAMP '2025-03-01 00:00:00'",
        )


class RawValueRules(unittest.TestCase):
    def test_integers_must_fit_32_bits(self):
        self.assertTrue(gate.check_value("int", None, "2147483647"))
        self.assertFalse(gate.check_value("int", None, "2147483648"))
        self.assertFalse(gate.check_value("int", None, "12.0"))

    def test_decimals_keep_precision_and_scale(self):
        self.assertTrue(gate.check_value("decimal", (10, 2), "99999999.99"))
        self.assertFalse(gate.check_value("decimal", (10, 2), "1.999"))

    def test_dates_must_match_the_format_exactly(self):
        self.assertTrue(gate.check_value("date", "%Y-%m-%d", "2025-03-01"))
        self.assertFalse(gate.check_value("date", "%Y-%m-%d", "2025-3-1"))

    def test_unknown_or_missing_vocabulary_is_rejected(self):
        self.assertFalse(gate.check_value("in_set", {"delivered", "pending"}, None))
        self.assertFalse(gate.check_value("in_set", {"delivered", "pending"}, "Delivered"))


class RawColumns(unittest.TestCase):
    def test_a_renamed_or_retyped_column_is_reported(self):
        expected = {"order_id": "string", "price_ghs": "decimal(10,2)"}
        found = {"order_id": "int64", "price": "decimal(10,2)"}
        missing, unexpected, types = gate.diff_columns(expected, found)
        self.assertEqual((missing, unexpected), (["price_ghs"], ["price"]))
        self.assertEqual(types, [("order_id", "string", "int64")])

    def test_impossible_folder_date_is_reported(self):
        match = re.match(r"ingest_date=(?P<ingest_date>[\d-]+)", "ingest_date=2025-02-30")
        self.assertIn("not a real date", gate.folder_values_ok(match))


class DeadRuns(unittest.TestCase):
    def test_record_left_running_is_abandoned(self):
        event, code, _ = pipeline.classify_record({"run_id": "r1", "state": "running"}, {"started"})
        self.assertEqual((event, code), ("abandoned", None))

    def test_exit_zero_without_a_success_row_is_a_failure(self):
        record = {"run_id": "r2", "state": "finished", "exit_code": 0, "outcome": "succeeded"}
        self.assertEqual(pipeline.classify_record(record, {"started"})[0], "failed")


class StaleRuns(unittest.TestCase):
    def test_status_flags_only_the_run_whose_processes_are_gone(self):
        me = launch.proc_info(os.getpid())
        alive = {"run_id": "r-alive", "launcher_pid": me["pid"], "launcher_start": me["start"]}
        dead = {"run_id": "r-dead", "launcher_pid": -1, "launcher_start": 0}
        with tempfile.TemporaryDirectory() as logs:
            for record in (alive, dead):
                with open(os.path.join(logs, f"{record['run_id']}.json"), "w") as out:
                    json.dump({"state": "running", "job": "pipeline.py", "job_leader_pid": -1, **record}, out)
            with mock.patch.object(config, "LOG_DIR", Path(logs)), contextlib.redirect_stdout(io.StringIO()) as shown:
                launch.status()
        flagged = [line for line in shown.getvalue().splitlines() if "STALE" in line]
        self.assertEqual(len(flagged), 1)
        self.assertIn("r-dead", flagged[0])
        self.assertNotIn("r-alive", flagged[0])


class DatasetGuard(unittest.TestCase):
    def refused(self, found, requested):
        with self.assertRaises(pipeline.StageStop) as stop:
            pipeline.check_same_dataset(found, requested, "kk")
        self.assertEqual(stop.exception.code, config.EXIT_DATA_CHECK)

    def test_same_dataset_or_no_earlier_build_is_allowed(self):
        pipeline.check_same_dataset({"history"}, "history", "kk")
        pipeline.check_same_dataset(set(), "dev", "kk")

    def test_another_dataset_is_refused(self):
        self.refused({"history"}, "dev")

    def test_a_failed_rebuild_from_another_dataset_blocks_both(self):
        events = [("history", "started"), ("history", "succeeded"), ("scale3", "started")]
        found = pipeline.datasets_after(events)
        self.assertEqual(found, {"history", "scale3"})
        self.refused(found, "history")
        self.refused(found, "scale3")

    def test_a_success_or_a_failed_rebuild_of_the_same_dataset_is_allowed(self):
        events = [("history", "started"), ("history", "succeeded"), ("history", "started")]
        pipeline.check_same_dataset(pipeline.datasets_after(events), "history", "kk")
        events += [("dev", "started"), ("history", "started"), ("history", "succeeded")]
        self.assertEqual(pipeline.datasets_after(events), {"history"})


# ------------------------------------------------------------------ transforms, on hand-made rows
ARROW = {
    "string": pa.string(),
    "int32": pa.int32(),
    "int64": pa.int64(),
    "double": pa.float64(),
    "decimal(12,2)": pa.decimal128(12, 2),
    "timestamp_utc": pa.timestamp("us", tz="UTC"),
    "timestamp_ntz": pa.timestamp("us"),
}


def write_raw(root, rel, variant, rows):
    """Write rows (dicts) as one raw Parquet file in the declared format of the variant; missing columns are null."""
    columns = schemas.BY_NAME[variant].columns
    path = os.path.join(root, rel)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    schema = pa.schema([(c, ARROW[kind]) for c, kind in columns])
    pq.write_table(pa.Table.from_pylist([{c: row.get(c) for c, _ in columns} for row in rows], schema=schema), path)


def at(text):
    """'2025-06-13 10:30' -> datetime."""
    return dt.datetime.strptime(text, "%Y-%m-%d %H:%M")


class SparkCase(unittest.TestCase):
    """One local Spark session and one temporary folder for raw files and the test catalog "t"."""

    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        warnings.simplefilter("ignore", ResourceWarning)  # sockets PySpark leaves to the garbage collector
        cls.root = tempfile.mkdtemp(prefix="kk-test-")
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("kk-tests")
            .config("spark.sql.session.timeZone", config.SESSION_TIMEZONE)
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.eventLog.enabled", "false")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.catalog.t", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.t.type", "hadoop")
            .config("spark.sql.catalog.t.warehouse", os.path.join(cls.root, "warehouse"))
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.products = cls.spark.createDataFrame([(1, "Fashion")], "product_id int, category string")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.root, ignore_errors=True)

    def folder(self):
        """A new empty dataset root."""
        return tempfile.mkdtemp(dir=self.root)


def order(order_id, status, exported, channel="web", ordered="2025-06-01 10:00", quantity=2):
    """One raw order line in the older export format."""
    return {
        "order_id": order_id,
        "line_no": 1,
        "customer_id": 7,
        "product_id": 1,
        "quantity": quantity,
        "unit_price_ghs": Decimal("50.00"),
        "discount_ghs": Decimal("10.00"),
        "order_ts": at(ordered),
        "channel": channel,
        "city": "Accra",
        "status": status,
        "exported_at": at(exported),
    }


class OrderTransforms(SparkCase):
    def build(self, first_export, second_export):
        root = self.folder()
        for day, rows in (("2025-06-02", first_export), ("2025-07-02", second_export)):
            write_raw(root, f"orders/export_date={day}/part-00000.parquet", "orders_v1", rows)
        return pipeline.build_orders(self.spark, root, "test", self.products)

    def test_latest_copy_wins_and_app_clock_is_put_back_one_hour(self):
        _, lines, _, stats = self.build(
            [order("A", "pending", "2025-06-02 01:00"), order("B", "delivered", "2025-06-02 01:00", "app")],
            [order("A", "delivered", "2025-07-02 01:00"), order("B", "delivered", "2025-07-02 01:00", "app")],
        )
        got = {r.order_id: r for r in lines.collect()}
        self.assertEqual((stats["n_x"], len(got)), (4, 2))  # four exported rows, two order lines
        a = got["A"]
        self.assertEqual((a.status, a.status_first_exported, a.export_copies), ("delivered", "pending", 2))
        self.assertEqual(got["A"].net_ghs, Decimal("90.00"))
        self.assertEqual((got["A"].order_ts_utc, got["A"].clock_corrected), (at("2025-06-01 10:00"), False))
        self.assertEqual((got["B"].order_ts_utc, got["B"].clock_corrected), (at("2025-06-01 09:00"), True))

    def test_a_status_that_goes_backwards_stops_the_run(self):
        with self.assertRaises(pipeline.StageStop):
            self.build([order("A", "delivered", "2025-06-02 01:00")], [order("A", "pending", "2025-07-02 01:00")])

    def test_a_later_copy_that_changes_the_quantity_stops_the_run(self):
        with self.assertRaises(pipeline.StageStop):
            changed = order("A", "pending", "2025-07-02 01:00", quantity=3)
            self.build([order("A", "pending", "2025-06-02 01:00")], [changed])


def event(event_id, kind, when, **price):
    """One raw clickstream event; the price column depends on the layout."""
    return {"event_id": event_id, "session_id": "s", "product_id": 1, "event_type": kind, "event_ts": when, **price}


class EventTransforms(SparkCase):
    def build(self, resent_price):
        root = self.folder()
        old = event("e1", "page_view", at("2025-06-13 10:00"), price_ghs=12.5)
        write_raw(root, "clickstream/year=2025/month=06/part-00000.parquet", "clickstream_legacy", [old])
        utc = at("2025-08-01 10:00").replace(tzinfo=dt.timezone.utc)
        for day, pesewas in (("2025-08-01", 1250), ("2025-08-02", resent_price)):
            new = event("e2", "add_to_cart", utc, price_pesewas=pesewas)
            write_raw(root, f"clickstream/ingest_date={day}/part-00000.parquet", "clickstream_new", [new])
        return pipeline.build_events(self.spark, root, "test", self.products)

    def test_both_layouts_become_one_and_a_resent_event_counts_once(self):
        events, rejected, stats = self.build(resent_price=1250)
        got = {r.event_id: r for r in events.collect()}
        self.assertEqual((stats["raw_rows"], stats["expected_events"], len(got)), (3, 2, 2))
        self.assertEqual((got["e1"].event_type, got["e1"].event_type_raw), ("view", "page_view"))
        self.assertEqual({got["e1"].price_ghs, got["e2"].price_ghs}, {Decimal("12.50")})  # cedis and pesewas
        self.assertEqual([r.reason_code for r in rejected.collect()], ["duplicate_event_identical"])

    def test_the_same_event_id_with_different_content_stops_the_run(self):
        with self.assertRaises(pipeline.StageStop):
            self.build(resent_price=999)


class Corrections(SparkCase):
    def corrections(self, *rows):
        root = self.folder()
        os.makedirs(os.path.join(root, "corrections"))
        with open(os.path.join(root, config.REFERENCE_FILES["correction_list"]), "w", encoding="utf-8") as f:
            f.write("order_id,line_no,correct_discount_ghs,reason,raised_on\n" + "".join(r + "\n" for r in rows))
        return pipeline.build_correction_list(self.spark, root, "test")

    def test_an_identical_repeat_is_marked_and_a_conflicting_one_stops_the_run(self):
        row = "A,1,25.00,missed discount,2025-07-10"
        marks = sorted(r.duplicate_status for r in self.corrections(row, row).collect())
        self.assertEqual(marks, ["duplicate_identical", "first"])
        with self.assertRaises(pipeline.StageStop):
            self.corrections(row, "A,1,30.00,missed discount,2025-07-10")

    def test_the_merge_changes_only_the_corrected_line_and_keeps_the_earlier_version(self):
        root = self.folder()
        rows = [order("A", "delivered", "2025-06-02 01:00"), order("B", "delivered", "2025-06-02 01:00")]
        write_raw(root, "orders/export_date=2025-06-02/part-00000.parquet", "orders_v1", rows)
        _, lines, _, _ = pipeline.build_orders(self.spark, root, "test", self.products)
        table = "t.db.corrected_lines"
        replace_table(self.spark, table, lines, schemas.CURATED["order_lines"], "r1")
        before = current_snapshot(self.spark, table)
        finance = self.corrections("A,1,25.00,missed discount,2025-07-10")
        tag, _ = pipeline.apply_corrections(self.spark, table, before, finance, "r2")
        got = {r.order_id: r for r in self.spark.table(table).collect()}
        self.assertEqual((got["A"].discount_ghs, got["A"].net_ghs, got["A"].is_corrected), (25, 75, True))
        self.assertEqual((got["A"].discount_ghs_original, got["B"].net_ghs, got["B"].is_corrected), (10, 90, False))
        earlier = self.spark.sql(f"SELECT sum(net_ghs) FROM {table} VERSION AS OF '{tag}'").collect()[0][0]
        self.assertEqual(earlier, 180)


class PromotionResults(SparkCase):
    def table(self, name, rows):
        """Create t.db.<name> with the declared columns; columns not given are null."""
        columns = schemas.CURATED[name]
        ddl = ", ".join(f"{c} {kind}" for c, kind in columns)
        df = self.spark.createDataFrame([tuple(row.get(c) for c, _ in columns) for row in rows], ddl)
        replace_table(self.spark, f"t.db.{name}", df, columns, "r1")

    def measure(self, ordinary):
        """Performance row of one flash sale on 2025-06-13, with one 100 GHS order on each ordinary day given."""

        def line(order_id, day, net, code=None):
            value = Decimal(net)
            return {
                "order_id": order_id,
                "line_no": 1,
                "product_id": 1,
                "category": "Fashion",
                "status": "delivered",
                "promo_code": code,
                "order_ts_utc": at(f"{day} 11:00"),
                "gross_ghs": value,
                "net_ghs": value,
                "discount_ghs": Decimal("0.00"),
            }

        promotion = {
            "promo_code": "P1",
            "scope": "category",
            "scope_category": "Fashion",
            "discount_pct": Decimal("20.00"),
            "starts_at_utc": at("2025-06-13 10:00"),
            "ends_at_utc": at("2025-06-13 12:00"),
        }
        view = {"event_id": "v1", "category": "Fashion", "event_type": "view", "event_ts": at("2025-06-13 10:30")}
        baseline = [line(f"b{i}", day, "100.00") for i, day in enumerate(ordinary)]
        self.table("promotions", [promotion])
        self.table("order_lines", [line("p", "2025-06-13", "300.00", "P1"), *baseline])
        self.table("events", [view])
        with mock.patch.object(config, "CATALOG", "t"):
            pipeline.write_promotion_performance(self.spark, "db", "r2", "db")
        return self.spark.table("t.db.promotion_performance").collect()[0]

    def test_lift_is_the_promotion_window_minus_the_average_of_four_ordinary_days(self):
        ordinary = ("2025-05-30", "2025-06-06", "2025-06-20", "2025-06-27")  # the Fridays around the promotion
        got = self.measure(ordinary)
        self.assertEqual((got.baseline_quality, got.baseline_days), ("full", 4))
        self.assertEqual([str(d) for d in got.baseline_dates], list(ordinary))
        money = (got.promo_net_ghs, got.base_net_ghs, got.lift_net_ghs, got.lift_net_pct)
        self.assertEqual(money, (300, 100, 200, 200))
        self.assertEqual((got.views, got.base_views, got.lift_views), (1, 0, 1))

    def test_no_lift_is_reported_with_fewer_than_four_ordinary_days(self):
        got = self.measure(("2025-05-30", "2025-06-06", "2025-06-20"))  # the orders end on 20 June
        self.assertEqual((got.baseline_quality, got.baseline_days), ("insufficient", 3))
        self.assertEqual((got.base_net_ghs, got.lift_net_ghs, got.lift_net_pct, got.lift_views), (None,) * 4)
        self.assertEqual(got.promo_net_ghs, 300)


class PinnedRun(SparkCase):
    def test_later_month_runs_replace_only_their_tables(self):
        runs = [
            ("r0", "month", "month", '{"a": 1}'),
            ("r1", "all", "full", '{"a": 10, "b": 20}'),
            ("r2", "month", "month", '{"a": 11}'),
        ]
        self.assertEqual(published_versions(runs), ("r2", {"a": 11, "b": 20}))
        self.assertEqual(published_versions(runs[:1]), (None, {}))

    def test_a_session_keeps_reading_the_published_version_and_refuses_a_missing_one(self):
        def rows(sql):
            return [r.x for r in self.spark.sql(sql).collect()]

        self.spark.sql("CREATE TABLE t.pin.items (x INT) USING iceberg")
        self.spark.sql("INSERT INTO t.pin.items VALUES (1)")
        published = current_snapshot(self.spark, "t.pin.items")
        self.spark.sql(
            "CREATE TABLE t.pin.pipeline_runs "
            "(run_id STRING, stage STRING, mode STRING, snapshot_ids STRING, event STRING, event_at INT) USING iceberg"
        )
        add_run = "INSERT INTO t.pin.pipeline_runs VALUES ('{}', 'all', 'full', '{}', 'succeeded', {})"
        self.spark.sql(add_run.format("r1", f'{{"items": {published}}}', 1))
        self.spark.sql("INSERT INTO t.pin.items VALUES (2)")  # a later, unpublished write
        with mock.patch.object(config, "CATALOG", "t"):
            self.assertEqual(pin_published_run(self.spark, "pin"), "r1")
            self.assertEqual(rows("SELECT x FROM pinned_items"), [1])
            self.spark.sql(add_run.format("r2", '{"items": 1}', 2))
            with self.assertRaisesRegex(RuntimeError, "snapshot expired"):
                pin_published_run(self.spark, "pin")


if __name__ == "__main__":
    unittest.main()
