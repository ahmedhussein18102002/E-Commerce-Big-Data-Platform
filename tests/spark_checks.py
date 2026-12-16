"""Real local Spark integration checks (no Docker or S3 server required)."""
from decimal import Decimal
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import unittest

from pipeline.catalog import SOURCES, independent_totals
from pipeline.runtime import session
from scripts.demo_data import create
from spark.batch import ingest, load_bronze, model_frames


class DiskLake:
    """Test double for object storage; Spark writes and re-reads actual Parquet."""
    def __init__(self, base):
        self.base = base

    def upload(self, path, key):
        destination = self.base / key
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, destination)

    def download(self, key, path):
        path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(self.base / key, path)
        return path

    def put_json(self, key, value):
        path = self.base / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value))

    def get_json(self, key):
        return json.loads((self.base / key).read_text())


class SparkChecks(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = session("pipeline-spark-test")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def _raw(self, root):
        return {table: self.spark.read.option("header", True).option("multiLine", True).option("escape", '"')
                .csv(str(root / name)) for table, (name, _) in SOURCES.items()}

    def test_bronze_parquet_counts_and_gold_reconciliation(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            create(root / "input")
            lake = DiskLake(root / "lake")
            m = ingest(self.spark, lake, root / "input")
            manifest, raw = load_bronze(self.spark, lake, root / "read")
            self.assertEqual(m, manifest)
            self.assertEqual(len(raw), 9)
            self.assertEqual(raw["reviews"].count(), 2)
            _, gold = model_frames(raw)
            facts = gold["fact_order_item"].collect()
            orders = gold["fact_order"].collect()
            self.assertEqual(len(facts), 4)
            self.assertEqual(len(orders), 3)
            self.assertEqual(sum(row.price for row in facts), Decimal("250.00"))
            self.assertEqual(sum(row.revenue for row in orders), Decimal("250.00"))
            self.assertEqual(sum(row.revenue for row in gold["daily_sales"].collect()), Decimal("250.00"))
            rfm = {r.customer_unique_id: r for r in gold["customer_rfm"].collect()}
            self.assertEqual(rfm["u1"].frequency, 2)
            self.assertEqual(rfm["u1"].monetary, Decimal("175.00"))
            self.assertEqual(rfm["u1"].recency_days, 5)
            self.assertEqual(independent_totals(root / "input")["revenue"], Decimal("250.00"))

    def test_negative_amount_rejected(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            create(root, bad=True)
            with self.assertRaisesRegex(ValueError, "negative"):
                model_frames(self._raw(root))

    def test_duplicate_customer_rejected(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            create(root)
            with (root / SOURCES["customers"][0]).open("a") as f:
                f.write("c1,u1,SP\n")
            with self.assertRaisesRegex(ValueError, "duplicate"):
                model_frames(self._raw(root))
