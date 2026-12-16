import csv
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import random
import tempfile
import unittest
from zipfile import ZipFile

from dashboard.bundle import assets, chart_specs, make_bundle
from generator.events import make_session
from pipeline.catalog import SOURCES, independent_totals, inspect_sources, money
from scripts.demo_data import create
from scripts.fetch_olist import extract
from spark.stream import range_key


class CatalogTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        create(self.root)

    def test_all_nine_sources_and_multiline_csv(self):
        manifest = inspect_sources(self.root)
        self.assertEqual(set(manifest["tables"]), set(SOURCES))
        self.assertEqual(manifest["tables"]["reviews"]["rows"], 2)
        self.assertEqual(manifest, inspect_sources(self.root))

    def test_independent_revenue(self):
        self.assertEqual(independent_totals(self.root), {
            "revenue": Decimal("250.00"), "orders": 3, "items": 4
        })

    def test_negative_value_rejected(self):
        create(self.root, bad=True)
        with self.assertRaisesRegex(ValueError, "negative"):
            independent_totals(self.root)

    def test_duplicates_rejected(self):
        path = self.root / SOURCES["items"][0]
        with path.open("a") as handle:
            handle.write("o1,1,p1,100.00,10.00\n")
        with self.assertRaisesRegex(ValueError, "duplicate"):
            independent_totals(self.root)

    def test_money_no_float_rounding(self):
        self.assertEqual(money("1.20", "price"), Decimal("1.20"))
        for invalid in ("NaN", "-0.01", "Infinity", "", "0.001"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                money(invalid, "price")

    def test_missing_file_is_actionable(self):
        (self.root / SOURCES["orders"][0]).unlink()
        with self.assertRaisesRegex(FileNotFoundError, "Missing"):
            inspect_sources(self.root)

    def test_safe_archive_extraction(self):
        archive = self.root / "original.zip"
        with ZipFile(archive, "w") as z:
            for name, _ in SOURCES.values():
                z.write(self.root / name, "olist/" + name)
            z.writestr("../../outside.txt", "never extracted")
        target = self.root / "extracted"
        self.assertEqual(extract(archive, target)["snapshot"], inspect_sources(self.root)["snapshot"])
        self.assertFalse((self.root.parent / "outside.txt").exists())


class EventTests(unittest.TestCase):
    def test_session_order_and_ids(self):
        rng = random.Random(7)
        all_ids = set()
        seen_purchase = False
        for _ in range(40):
            events = make_session(["p1", "p2"], rng, now=lambda: datetime(2026, 1, 1, tzinfo=timezone.utc))
            stages = [e["event_type"] for e in events]
            self.assertEqual(stages, ["view", "add_to_cart", "purchase"][:len(stages)])
            self.assertEqual(len({e["session_id"] for e in events}), 1)
            self.assertEqual(len({e["product_id"] for e in events}), 1)
            for event in events:
                self.assertNotIn(event["event_id"], all_ids)
                all_ids.add(event["event_id"])
                self.assertTrue(event["event_timestamp"].endswith("+00:00"))
            seen_purchase |= "purchase" in stages
        self.assertTrue(seen_purchase)

    def test_offset_replay_key_stable_and_range_sensitive(self):
        ranges = [("clickstream", 1, 5, 9), ("clickstream", 0, 0, 5)]
        self.assertEqual(range_key(ranges), range_key(list(reversed(ranges))))
        self.assertNotEqual(range_key(ranges), range_key([("clickstream", 1, 5, 10)]))


class DashboardTests(unittest.TestCase):
    def test_export_has_five_charts_and_valid_links(self):
        bundle = assets("postgresql+psycopg2://dashboard_reader:REPLACE_ME@postgres:5432/ecommerce")
        datasets = {v["uuid"] for k, v in bundle.items() if k.startswith("datasets/")}
        charts = {v["uuid"] for k, v in bundle.items() if k.startswith("charts/")}
        self.assertEqual(len(charts), 5)
        for k, v in bundle.items():
            if k.startswith("charts/"):
                self.assertIn(v["dataset_uuid"], datasets)
        layout = bundle["dashboards/ecommerce.yaml"]["position"]
        self.assertEqual({node["meta"]["uuid"] for node in layout.values()
                          if isinstance(node, dict) and node["type"] == "CHART"}, charts)
        # Committed import assets are generated from the same source, no credentials.
        root = Path(__file__).resolve().parents[1] / "dashboard" / "export"
        for name, data in bundle.items():
            self.assertEqual(data, json.loads((root / name).read_text()))

    def test_zip_uses_native_asset_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "dashboard.zip"
            make_bundle(path, "postgresql://reader:REPLACE_ME@postgres/ecommerce")
            with ZipFile(path) as archive:
                self.assertIn("dashboard_export/metadata.yaml", archive.namelist())
                self.assertEqual(len([name for name in archive.namelist() if "/charts/" in name]), 5)
                self.assertTrue(all(name.endswith(".yaml") for name in archive.namelist()))
