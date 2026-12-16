"""Olist source contracts and independent, decimal-accurate CSV acceptance checks."""
from __future__ import annotations

import csv
import hashlib
from decimal import Decimal, InvalidOperation
from pathlib import Path

# Every original CSV enters bronze unchanged in column semantics (strings).
SOURCES = {
    "customers": ("olist_customers_dataset.csv", ("customer_id", "customer_unique_id", "customer_state")),
    "orders": ("olist_orders_dataset.csv", ("order_id", "customer_id", "order_status", "order_purchase_timestamp")),
    "items": ("olist_order_items_dataset.csv", ("order_id", "order_item_id", "product_id", "price", "freight_value")),
    "products": ("olist_products_dataset.csv", ("product_id", "product_category_name")),
    "categories": ("product_category_name_translation.csv", ("product_category_name", "product_category_name_english")),
    "payments": ("olist_order_payments_dataset.csv", ("order_id", "payment_sequential", "payment_value")),
    "reviews": ("olist_order_reviews_dataset.csv", ("review_id", "order_id")),
    "sellers": ("olist_sellers_dataset.csv", ("seller_id", "seller_state")),
    "geolocation": ("olist_geolocation_dataset.csv", ("geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng")),
}


def records(path: Path, columns: tuple[str, ...]):
    with path.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle, strict=True)
        fields = reader.fieldnames or []
        if len(set(fields)) != len(fields) or not set(columns).issubset(fields):
            raise ValueError(f"{path.name}: missing required or duplicate header columns")
        for row in reader:
            if None in row or any(value is None for value in row.values()):
                raise ValueError(f"{path.name}: malformed record at line {reader.line_num}")
            yield row


def inspect_sources(root: Path) -> dict:
    tables = {}
    fingerprint = hashlib.sha256()
    for table, (name, cols) in sorted(SOURCES.items()):
        path = root / name
        if not path.is_file():
            raise FileNotFoundError(f"Missing {path}; place the nine Olist CSV files in the input directory.")
        digest = hashlib.sha256()
        with path.open("rb") as f:
            for chunk in iter(lambda: f.read(1024 * 1024), b""):
                digest.update(chunk)
        sha = digest.hexdigest()
        rows = sum(1 for _ in records(path, cols))
        if rows == 0:
            raise ValueError(f"{name}: source is empty")
        fingerprint.update(f"{name}:{sha}\n".encode())
        tables[table] = {"file": name, "sha256": sha, "rows": rows}
    return {"snapshot": fingerprint.hexdigest(), "tables": tables}


def money(value: str, label: str) -> Decimal:
    try:
        amount = Decimal(value)
        if not amount.is_finite() or amount < 0 or amount != amount.quantize(Decimal("0.01")):
            raise ValueError
        return amount
    except (InvalidOperation, ValueError):
        raise ValueError(f"{label}: invalid or negative amount {value!r}") from None


def independent_totals(root: Path) -> dict:
    """Compute delivered merchandise revenue independently of Spark and SQL."""
    order_map = {}
    for row in records(root / SOURCES["orders"][0], SOURCES["orders"][1]):
        oid = row["order_id"].strip()
        if not oid or oid in order_map:
            raise ValueError("orders: missing or duplicate order_id")
        order_map[oid] = row["order_status"].strip()
    total, item_count = Decimal("0.00"), 0
    delivered_ids, keys = set(), set()
    for row in records(root / SOURCES["items"][0], SOURCES["items"][1]):
        oid = row["order_id"].strip()
        try:
            seq = int(row["order_item_id"])
        except ValueError:
            raise ValueError("items: order_item_id must be an integer") from None
        key = (oid, seq)
        if not oid or seq <= 0 or key in keys or oid not in order_map or not row["product_id"].strip():
            raise ValueError("items: missing key, duplicate item, invalid sequence or orphan order")
        keys.add(key)
        price = money(row["price"], "items.price")
        money(row["freight_value"], "items.freight_value")
        if order_map[oid] == "delivered":
            total += price
            item_count += 1
            delivered_ids.add(oid)
    return {"revenue": total, "items": item_count, "orders": len(delivered_ids)}
