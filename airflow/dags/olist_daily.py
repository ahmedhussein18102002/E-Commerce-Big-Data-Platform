"""Daily Olist batch DAG (Airflow 3 public Task SDK)."""
from datetime import datetime, timedelta, timezone
import os
import subprocess

from airflow.sdk import dag, task


def run(stage):
    subprocess.run(
        ["/home/airflow/pipeline-venv/bin/python", "-m", "spark.batch", stage],
        cwd="/opt/project", env=os.environ.copy(), check=True,
    )


@dag(
    dag_id="olist_daily", schedule="0 2 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False, max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["olist", "batch"],
)
def olist_daily():
    @task
    def ingest():
        run("ingest")

    @task
    def model():
        run("model")

    @task
    def quality():
        run("quality")

    ingest() >> model() >> quality()


olist_daily()
