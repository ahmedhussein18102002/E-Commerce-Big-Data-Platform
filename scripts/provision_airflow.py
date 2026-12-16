"""Create a separate metadata database and login on the existing local PostgreSQL."""
from pipeline.runtime import connect, required


def main():
    from psycopg import sql

    with connect() as conn:
        conn.autocommit = True
        if not conn.execute("SELECT 1 FROM pg_roles WHERE rolname = 'airflow_meta'").fetchone():
            conn.execute("CREATE ROLE airflow_meta LOGIN")
        conn.execute(sql.SQL("ALTER ROLE airflow_meta PASSWORD {}").format(sql.Literal(required("AIRFLOW_DB_PASSWORD"))))
        if not conn.execute("SELECT 1 FROM pg_database WHERE datname = 'airflow_meta'").fetchone():
            conn.execute("CREATE DATABASE airflow_meta OWNER airflow_meta")
    print("Airflow metadata database ready.")


if __name__ == "__main__":
    main()
