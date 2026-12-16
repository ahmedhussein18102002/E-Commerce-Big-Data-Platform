"""Transactional warehouse publishing and acceptance queries."""
from pathlib import Path

from pipeline.runtime import connect, required

SCHEMA = Path(__file__).with_name("schema.sql")
BATCH_TABLES = (
    "dim_customer", "dim_product", "fact_order", "fact_order_item",
    "daily_sales", "customer_rfm",
)


def ensure_schema(conn):
    from psycopg import sql

    conn.execute(SCHEMA.read_text(encoding="utf-8"))
    # Superset has a dedicated read-only database login. Fixed identifier, escaped secret.
    password = required("WAREHOUSE_READER_PASSWORD")
    if not conn.execute("SELECT 1 FROM pg_roles WHERE rolname = 'dashboard_reader'").fetchone():
        conn.execute("CREATE ROLE dashboard_reader LOGIN")
    conn.execute(sql.SQL("ALTER ROLE dashboard_reader PASSWORD {}").format(sql.Literal(password)))
    conn.execute("GRANT USAGE ON SCHEMA analytics TO dashboard_reader")
    conn.execute("GRANT SELECT ON ALL TABLES IN SCHEMA analytics TO dashboard_reader")
    conn.execute("ALTER DEFAULT PRIVILEGES IN SCHEMA analytics GRANT SELECT ON TABLES TO dashboard_reader")


def init():
    with connect() as conn:
        conn.execute("SELECT pg_advisory_xact_lock(58200401)")
        ensure_schema(conn)


def _copy(conn, table, frame):
    from psycopg import sql
    statement = sql.SQL("COPY analytics.{} ({}) FROM STDIN").format(
        sql.Identifier(table), sql.SQL(", ").join(map(sql.Identifier, frame.columns))
    )
    with conn.cursor().copy(statement) as copy:
        for row in frame.toLocalIterator():
            copy.write_row(tuple(row))


def _verify(conn, snapshot, expected):
    item = conn.execute("SELECT count(*), coalesce(sum(price), 0) FROM analytics.fact_order_item").fetchone()
    order = conn.execute("SELECT count(*), coalesce(sum(revenue), 0) FROM analytics.fact_order").fetchone()
    daily = conn.execute("SELECT coalesce(sum(revenue), 0) FROM analytics.daily_sales").fetchone()[0]
    rfm = conn.execute("SELECT coalesce(sum(monetary), 0), coalesce(sum(frequency), 0) FROM analytics.customer_rfm").fetchone()
    state = conn.execute("SELECT snapshot FROM analytics.pipeline_state WHERE pipeline = 'olist'").fetchone()
    expected_revenue = expected["revenue"]
    if item != (expected["items"], expected_revenue) or order != (expected["orders"], expected_revenue):
        raise ValueError(f"Warehouse/source mismatch: items {item}; orders {order}; source {expected}")
    if daily != expected_revenue or rfm != (expected_revenue, expected["orders"]):
        raise ValueError("Gold rollups do not reconcile to direct CSV totals")
    if state != (snapshot,):
        raise ValueError("Warehouse snapshot does not match the input")
    print(f"Warehouse verified: {order[0]} delivered orders, {item[0]} items, BRL {expected_revenue:.2f} merchandise revenue.", flush=True)


def replace_batch(snapshot, frames, expected):
    from psycopg import sql

    with connect() as conn:
        # Serializes manual and Airflow batch updates. All old data survives a failed load.
        conn.execute("SELECT pg_advisory_xact_lock(58200401)")
        ensure_schema(conn)
        conn.execute(sql.SQL("TRUNCATE {}").format(sql.SQL(", ").join(
            sql.SQL("analytics.{}").format(sql.Identifier(table)) for table in BATCH_TABLES
        )))
        for table in BATCH_TABLES:
            _copy(conn, table, frames[table])
        conn.execute("""
            INSERT INTO analytics.pipeline_state(pipeline, snapshot) VALUES ('olist', %s)
            ON CONFLICT (pipeline) DO UPDATE SET snapshot = excluded.snapshot, loaded_at = now()
        """, (snapshot,))
        _verify(conn, snapshot, expected)


def verify_batch(snapshot, expected):
    with connect() as conn:
        _verify(conn, snapshot, expected)


if __name__ == "__main__":
    init()
    print("Analytics schema and read-only dashboard role initialized.")
