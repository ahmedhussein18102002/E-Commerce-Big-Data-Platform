"""Kafka Structured Streaming -> replay-safe bronze Parquet and PostgreSQL."""
from __future__ import annotations

import os
from pathlib import Path
from tempfile import TemporaryDirectory

from pipeline.runtime import Lake, connect, session, write_parquet
from warehouse.load import init


def range_key(ranges):
    # Kafka topic is fixed, partition offset ranges identify a microbatch on replay.
    import hashlib
    payload = "|".join(f"{t}:{p}:{lo}:{hi}" for t, p, lo, hi in sorted(ranges))
    return hashlib.sha256(payload.encode()).hexdigest()


def process_batch(raw, batch_id):
    from pyspark.sql import functions as f
    from pyspark.sql.types import StructType, StructField, StringType
    from pyspark import StorageLevel

    schema = StructType([StructField(name, StringType()) for name in (
        "event_id", "session_id", "product_id", "event_type", "event_timestamp"
    )])
    events = raw.select("topic", f.col("partition").alias("kafka_partition"), f.col("offset").alias("kafka_offset"),
                        f.col("value").cast("string").alias("raw_json")).withColumn(
        "event", f.from_json("raw_json", schema)
    ).select("topic", "kafka_partition", "kafka_offset", "raw_json", "event.*").withColumn(
        "event_timestamp", f.try_to_timestamp("event_timestamp")
    )
    valid = (
        f.col("event_id").isNotNull() & (f.length(f.trim("event_id")) > 0)
        & f.col("session_id").isNotNull() & (f.length(f.trim("session_id")) > 0)
        & f.col("product_id").isNotNull() & (f.length(f.trim("product_id")) > 0)
        & f.col("event_timestamp").isNotNull()
        & f.col("event_type").isin("view", "add_to_cart", "purchase")
    )
    events = events.withColumn("valid", f.coalesce(valid, f.lit(False))).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        if events.isEmpty():
            return
        ranges = [(r.topic, r.kafka_partition, r.lo, r.hi) for r in events.groupBy("topic", "kafka_partition")
                  .agg(f.min("kafka_offset").alias("lo"), f.max("kafka_offset").alias("hi")).collect()]
        key = f"bronze/clickstream/{range_key(ranges)}.parquet"
        with TemporaryDirectory(prefix="events-") as tmp:
            # Preserve every raw Kafka record, including invalid events, with a validity flag.
            write_parquet(Lake(), events, Path(tmp) / "events", key)
        accepted = events.where(f.col("valid")).select(
            "event_id", "topic", "kafka_partition", "kafka_offset",
            "event_timestamp", "event_type", "session_id", "product_id",
        )
        rows = [tuple(row) for row in accepted.toLocalIterator()]
        with connect() as conn:
            conn.execute("SET LOCAL TIME ZONE 'UTC'")
            conn.execute("SELECT pg_advisory_xact_lock(58200402)")
            with conn.cursor() as cur:
                cur.executemany("""
                    INSERT INTO analytics.clickstream_event
                        (event_id, topic, kafka_partition, kafka_offset, event_timestamp, event_type, session_id, product_id)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING
                """, rows)
            # Recompute only minutes affected by this microbatch from the deduplicated event table.
            minutes = sorted({row[4].replace(second=0, microsecond=0) for row in rows})
            for minute in minutes:
                conn.execute("""
                    INSERT INTO analytics.live_product_minute (minute,product_id,views,carts,purchases)
                    SELECT date_trunc('minute', event_timestamp), product_id,
                           count(*) FILTER (WHERE event_type='view'),
                           count(*) FILTER (WHERE event_type='add_to_cart'),
                           count(*) FILTER (WHERE event_type='purchase')
                      FROM analytics.clickstream_event
                     WHERE event_timestamp >= %s AND event_timestamp < %s + interval '1 minute'
                     GROUP BY 1,2
                    ON CONFLICT (minute,product_id) DO UPDATE SET
                      views=excluded.views,carts=excluded.carts,purchases=excluded.purchases
                """, (minute, minute))
        print(f"Microbatch {batch_id}: {len(rows)} valid, {events.count()-len(rows)} quarantined; {key}", flush=True)
    finally:
        events.unpersist()


def main():
    ready = Path("/tmp/stream-ready")
    ready.unlink(missing_ok=True)
    init()
    spark = session("ecommerce-live", streaming=True)
    try:
        stream = (spark.readStream.format("kafka")
                  .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092"))
                  .option("subscribe", os.getenv("CLICKSTREAM_TOPIC", "clickstream"))
                  .option("startingOffsets", "earliest")
                  .option("failOnDataLoss", "true")
                  .option("maxOffsetsPerTrigger", 1000).load())
        query = (stream.writeStream.foreachBatch(process_batch)
                 .option("checkpointLocation", os.getenv("STREAM_CHECKPOINT", "/checkpoints/clickstream-v1"))
                 .trigger(processingTime="10 seconds").start())
        ready.touch()
        query.awaitTermination()
    finally:
        ready.unlink(missing_ok=True)
        spark.stop()


if __name__ == "__main__":
    main()
