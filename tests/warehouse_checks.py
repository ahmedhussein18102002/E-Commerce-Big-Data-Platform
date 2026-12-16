"""Destructive only to the disposable integration analytics schema. Real PostgreSQL required."""
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from uuid import uuid4

from pipeline.catalog import SOURCES, independent_totals, inspect_sources
from pipeline.runtime import connect, session
from scripts.demo_data import create
from spark.batch import model_frames
from spark.stream import process_batch
from tests.spark_checks import DiskLake
from warehouse.load import init, replace_batch, verify_batch


class WarehouseChecks(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = session("warehouse-test")
        init()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_atomic_replace_rerun_and_rollback(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            create(root)
            raw = {name: self.spark.read.option("header", True).option("multiLine", True).option("escape", '"')
                   .csv(str(root / file)) for name, (file, _) in SOURCES.items()}
            silver, gold = model_frames(raw)
            expected = independent_totals(root)
            snapshot = inspect_sources(root)["snapshot"]
            frames = {**silver, **gold}
            replace_batch(snapshot, frames, expected)
            replace_batch(snapshot, frames, expected)
            with self.assertRaisesRegex(ValueError, "Warehouse/source mismatch"):
                replace_batch("should-rollback", frames, {**expected, "revenue": Decimal("999.99")})
            verify_batch(snapshot, expected)
            with connect() as conn:
                self.assertFalse(conn.execute(
                    "SELECT has_table_privilege('dashboard_reader','analytics.fact_order','INSERT')"
                ).fetchone()[0])

    def test_microbatch_replay_and_quarantine(self):
        test_id = "test-" + str(uuid4())
        timestamp = datetime.now(timezone.utc).isoformat()
        # Different topic for every test avoids colliding with actual Kafka offsets.
        def batch(offset, suffix, invalid=False):
            rows = []
            for i, stage in enumerate(("view", "add_to_cart", "purchase")):
                body = {"event_id": test_id + suffix + stage, "session_id": test_id + suffix,
                        "product_id": test_id, "event_type": stage, "event_timestamp": timestamp}
                rows.append((test_id, 0, offset + i, json.dumps(body).encode()))
            if invalid:
                rows.append((test_id, 0, offset + 3, b"{bad"))
            return self.spark.createDataFrame(rows, "topic string, partition int, offset long, value binary")

        with TemporaryDirectory() as directory:
            lake = DiskLake(Path(directory))
            with patch("spark.stream.Lake", return_value=lake):
                process_batch(batch(0, "-one", True), 0)
                process_batch(batch(0, "-one", True), 0)
                process_batch(batch(4, "-one"), 1)
                process_batch(batch(7, "-two"), 2)
            self.assertEqual(len(list(Path(directory).glob("bronze/clickstream/*.parquet"))), 3)
            with connect() as conn:
                n = conn.execute("SELECT count(*) FROM analytics.clickstream_event WHERE product_id=%s", (test_id,)).fetchone()[0]
                summary = conn.execute(
                    "SELECT sum(views+carts+purchases) FROM analytics.live_product_minute WHERE product_id=%s", (test_id,)
                ).fetchone()[0]
                self.assertEqual((n, summary), (6, 6))


if __name__ == "__main__":
    unittest.main()
