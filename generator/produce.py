"""Kafka producer. Generates synthetic sessions using the authentic Olist product IDs."""
import argparse
import json
import os
from pathlib import Path
import random
import time

from generator.events import make_session
from pipeline.catalog import SOURCES, records


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--sessions", type=int, default=0, help="0 = run continuously")
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--seed", type=int)
    args = parser.parse_args()
    if args.sessions < 0 or args.interval < 0:
        parser.error("sessions and interval must be nonnegative")
    path = Path(os.getenv("OLIST_INPUT_DIR", "/data/olist")) / SOURCES["products"][0]
    products = sorted({row["product_id"].strip() for row in records(path, SOURCES["products"][1]) if row["product_id"].strip()})
    if not products:
        raise ValueError("Product CSV is empty")

    from kafka import KafkaProducer
    from scripts.topic import create_topic

    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
    topic = os.getenv("CLICKSTREAM_TOPIC", "clickstream")
    create_topic()
    producer = KafkaProducer(
        bootstrap_servers=broker, acks="all", retries=10, max_in_flight_requests_per_connection=1,
        key_serializer=lambda k: k.encode(), value_serializer=lambda v: json.dumps(v).encode(),
    )
    rng, n = random.Random(args.seed), 0
    try:
        while not args.sessions or n < args.sessions:
            for event in make_session(products, rng):
                producer.send(topic, key=event["session_id"], value=event).get(timeout=15)
                print(f"Sent {event['event_type']} for session {event['session_id']}", flush=True)
            n += 1
            if args.interval:
                time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(timeout=15)
        producer.close(timeout=15)


if __name__ == "__main__":
    main()
