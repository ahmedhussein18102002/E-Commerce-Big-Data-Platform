"""Container-side live acceptance: send known IDs, wait <=60s for DB and verify replay."""
import argparse
from datetime import datetime, timezone
import json
import os
import time

from pipeline.runtime import connect


def emit(run_id, suffix=""):
    from kafka import KafkaProducer
    producer = KafkaProducer(bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092"),
                             acks="all", value_serializer=lambda v: json.dumps(v).encode())
    session_id = run_id + suffix
    timestamp = datetime.now(timezone.utc).isoformat()
    try:
        for stage in ("view", "add_to_cart", "purchase"):
            payload = {"event_id": session_id + ":" + stage, "session_id": session_id,
                       "product_id": "integration-test-" + run_id, "event_type": stage, "event_timestamp": timestamp}
            producer.send(os.getenv("CLICKSTREAM_TOPIC", "clickstream"), value=payload).get(timeout=10)
        producer.flush(timeout=10)
    finally:
        producer.close(timeout=10)


def check(run_id, expected, timeout=60):
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        with connect() as conn:
            n = conn.execute("SELECT count(*) FROM analytics.clickstream_event WHERE session_id = ANY(%s)",
                             ([run_id, run_id + "-after-restart"],)).fetchone()[0]
            summary = conn.execute("""
                SELECT coalesce(sum(views+carts+purchases),0)
                FROM analytics.live_product_minute WHERE product_id=%s
            """, ('integration-test-' + run_id,)).fetchone()[0]
        if n == expected and summary == expected:
            print(f"PASS: {n} unique events, minute summary updated, {time.monotonic()-start:.1f}s.", flush=True)
            return
        time.sleep(2)
    raise RuntimeError(f"Streaming did not reach expected {expected} unique events within {timeout}s")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("operation", choices=("emit-check", "replay-check"))
    p.add_argument("--run-id", required=True)
    args = p.parse_args()
    if args.operation == "emit-check":
        emit(args.run_id)
        check(args.run_id, 3)
    else:
        # Deliberately produce duplicate event IDs at new Kafka offsets; then send new events.
        emit(args.run_id)
        emit(args.run_id, "-after-restart")
        check(args.run_id, 6)


if __name__ == "__main__":
    main()
