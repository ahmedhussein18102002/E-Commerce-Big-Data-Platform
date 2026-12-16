"""Phases 1–2: immutable bronze, typed silver, gold summaries and atomic SQL refresh."""
from __future__ import annotations

import argparse
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from pipeline.catalog import SOURCES, independent_totals, inspect_sources
from pipeline.runtime import Lake, session, write_parquet
from spark.quality import assert_valid, assert_no_orphans

BRONZE_POINTER = "bronze/olist/_latest.json"
GOLD_POINTER = "gold/olist/_latest.json"


def ingest(spark, lake, root):
    manifest = inspect_sources(root)
    snapshot = manifest["snapshot"]
    # Raw-data metrics are independently calculated with csv.DictReader (including quoted newlines).
    with TemporaryDirectory(prefix="bronze-") as tmp:
        tmp = Path(tmp)
        for table, info in manifest["tables"].items():
            raw = (
                spark.read.option("header", True).option("multiLine", True)
                .option("mode", "FAILFAST").option("escape", '"')
                .csv(str(root / info["file"]))
            )
            if raw.count() != info["rows"]:
                raise ValueError(f"{table}: Spark and source row counts differ")
            key = f"bronze/olist/{snapshot}/{table}.parquet"
            write_parquet(lake, raw, tmp / table, key)
            # Check stored bytes, not just the DataFrame about to be written.
            stored = lake.download(key, tmp / f"{table}-check.parquet")
            count = spark.read.parquet(str(stored)).count()
            if count != info["rows"]:
                raise ValueError(f"{table}: bronze row count {count} != {info['rows']}")
            info["key"] = key
            print(f"bronze {table}: {count} / {info['rows']} source rows", flush=True)
    lake.put_json(f"bronze/olist/{snapshot}/manifest.json", manifest)
    lake.put_json(BRONZE_POINTER, manifest)
    return manifest


def load_bronze(spark, lake, tmp):
    manifest = lake.get_json(BRONZE_POINTER)
    frames = {}
    if set(manifest["tables"]) != set(SOURCES):
        raise ValueError("Bronze manifest does not contain all nine sources")
    for table, info in manifest["tables"].items():
        path = lake.download(info["key"], tmp / f"{table}.parquet")
        frames[table] = spark.read.parquet(str(path))
        if frames[table].count() != info["rows"]:
            raise ValueError(f"Bronze count mismatch: {table}")
    return manifest, frames


def model_frames(raw):
    from pyspark.sql import functions as f

    def clean(name):
        c = f.trim(f.col(name))
        return f.when(f.length(c) > 0, c)

    customers = raw["customers"].select(
        clean("customer_id").alias("customer_id"),
        clean("customer_unique_id").alias("customer_unique_id"),
        f.upper(clean("customer_state")).alias("region"),
    )
    categories = raw["categories"].select(
        clean("product_category_name").alias("category_pt"),
        clean("product_category_name_english").alias("category_en"),
    )
    products = raw["products"].select(
        clean("product_id").alias("product_id"),
        clean("product_category_name").alias("category_pt"),
    ).join(categories, "category_pt", "left").select(
        "product_id", f.coalesce("category_en", "category_pt", f.lit("unknown")).alias("category")
    )
    orders = raw["orders"].select(
        clean("order_id").alias("order_id"), clean("customer_id").alias("customer_id"),
        clean("order_status").alias("status"),
        f.expr("try_cast(order_purchase_timestamp as timestamp)").alias("purchase_ts"),
    )
    items = raw["items"].select(
        clean("order_id").alias("order_id"), f.expr("try_cast(order_item_id as int)").alias("item_id"),
        clean("product_id").alias("product_id"), f.expr("try_cast(price as decimal(18,2))").alias("price"),
        f.expr("try_cast(freight_value as decimal(18,2))").alias("freight"),
    )
    for name, frame, key, req, nonnegative in [
        ("customers", customers, ("customer_id",), ("customer_unique_id", "region"), ()),
        ("categories", categories, ("category_pt",), ("category_en",), ()),
        ("products", products, ("product_id",), ("category",), ()),
        ("orders", orders, ("order_id",), ("customer_id", "status", "purchase_ts"), ()),
        ("items", items, ("order_id", "item_id"), ("product_id",), ("price", "freight")),
    ]:
        assert_valid(frame, name, key, req, nonnegative)
    if items.where(f.col("item_id") <= 0).limit(1).count():
        raise ValueError("items: item_id must be positive")
    assert_no_orphans(orders, customers, "customer_id", "orders/customers")
    assert_no_orphans(items, orders, "order_id", "items/orders")
    assert_no_orphans(items, products, "product_id", "items/products")

    # Delivered item-line revenue excludes freight, cancellations, and payment installments.
    fact_items = items.join(orders.where(f.col("status") == "delivered"), "order_id").join(
        customers, "customer_id"
    ).join(products, "product_id").select(
        "order_id", "item_id", "product_id", "customer_id", "customer_unique_id",
        f.to_date("purchase_ts").alias("order_date"), "region", "category", "price", "freight",
    )
    fact_orders = fact_items.groupBy("order_id", "customer_id", "customer_unique_id", "order_date", "region").agg(
        f.sum("price").cast("decimal(20,2)").alias("revenue"), f.count("*").alias("item_count")
    )
    daily = fact_items.groupBy("order_date", "category", "region").agg(
        f.sum("price").cast("decimal(20,2)").alias("revenue"), f.countDistinct("order_id").alias("orders"),
    ).withColumn("aov", (f.col("revenue") / f.col("orders")).cast("decimal(20,2)"))
    # Reference date is one day past latest delivered purchase (historical, reproducible).
    latest = fact_orders.agg(f.date_add(f.max("order_date"), 1).alias("reference_date"))
    rfm = fact_orders.groupBy("customer_unique_id").agg(
        f.max("order_date").alias("last_purchase"),
        f.count("*").alias("frequency"), f.sum("revenue").cast("decimal(20,2)").alias("monetary"),
    ).crossJoin(latest).withColumn("recency_days", f.datediff("reference_date", "last_purchase")).select(
        "customer_unique_id", "last_purchase", "reference_date", "recency_days", "frequency", "monetary"
    )
    silver = {"dim_customer": customers, "dim_product": products, "orders": orders, "items": items}
    gold = {"fact_order_item": fact_items, "fact_order": fact_orders, "daily_sales": daily, "customer_rfm": rfm}
    return silver, gold


def model(spark, lake, root):
    from warehouse.load import replace_batch
    expected = independent_totals(root)
    source = inspect_sources(root)
    with TemporaryDirectory(prefix="model-") as tmp:
        tmp = Path(tmp)
        manifest, raw = load_bronze(spark, lake, tmp)
        if manifest["snapshot"] != source["snapshot"]:
            raise ValueError("Local CSVs changed since ingestion; rerun ingest")
        silver, gold = model_frames(raw)
        snapshot = manifest["snapshot"]
        # Compute/verify all curated tables before replacing any SQL tables.
        output = {"snapshot": snapshot, "tables": {}}
        for layer, frames in (("silver", silver), ("gold", gold)):
            for name, frame in frames.items():
                key = f"{layer}/olist/{snapshot}/{name}.parquet"
                part = write_parquet(lake, frame, tmp / f"{layer}-{name}", key)
                # Load the exact curated Parquet into the warehouse, avoiding repeated joins.
                frames[name] = spark.read.parquet(str(part))
                output["tables"][name] = {"key": key, "rows": frames[name].count()}
                print(f"{layer} {name}: {output['tables'][name]['rows']} rows", flush=True)
        replace_batch(snapshot, {**silver, **gold}, expected)
        # Publish pointer only after the SQL transaction succeeds.
        lake.put_json(f"gold/olist/{snapshot}/manifest.json", output)
        lake.put_json(GOLD_POINTER, output)


def quality(spark, lake, root):
    from warehouse.load import verify_batch
    with TemporaryDirectory(prefix="quality-") as tmp:
        manifest, _ = load_bronze(spark, lake, Path(tmp))
        actual = inspect_sources(root)
        if actual["snapshot"] != manifest["snapshot"]:
            raise ValueError("Local data does not match bronze manifest")
        if not all(actual["tables"][n]["rows"] == t["rows"] for n, t in manifest["tables"].items()):
            raise ValueError("Bronze row counts do not match local CSV records")
        gold = lake.get_json(GOLD_POINTER)
        if gold["snapshot"] != manifest["snapshot"]:
            raise ValueError("Gold and bronze snapshots differ")
        for name, info in gold["tables"].items():
            stored = lake.download(info["key"], Path(tmp) / f"curated-{name}.parquet")
            if spark.read.parquet(str(stored)).count() != info["rows"]:
                raise ValueError(f"Curated Parquet row count mismatch: {name}")
        verify_batch(manifest["snapshot"], independent_totals(root))
    print("PASS: nine bronze counts, snapshot consistency, warehouse keys and direct CSV revenue.", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=["ingest", "model", "quality", "all"])
    parser.add_argument("--input", type=Path, default=Path(os.getenv("OLIST_INPUT_DIR", "/data/olist")))
    args = parser.parse_args()
    spark = session("olist-batch")
    try:
        lake = Lake()
        if args.stage in ("ingest", "all"):
            ingest(spark, lake, args.input)
        if args.stage in ("model", "all"):
            model(spark, lake, args.input)
        if args.stage in ("quality", "all"):
            quality(spark, lake, args.input)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
