"""Shared infrastructure clients. Imports are lazy to keep unit tests dependency-free."""
from __future__ import annotations

import json
import os
from pathlib import Path


def required(name):
    value = os.environ.get(name)
    if not value or value == "GENERATE_ME":
        raise RuntimeError(f"Missing {name}. Run make env and use Docker Compose.")
    return value


def connect():
    import psycopg
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"), port=int(os.getenv("POSTGRES_INTERNAL_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "ecommerce"), user=os.getenv("POSTGRES_USER", "ecommerce"),
        password=required("POSTGRES_PASSWORD"), connect_timeout=15,
    )


class Lake:
    def __init__(self):
        import boto3
        from botocore.config import Config
        self.bucket = os.getenv("S3_BUCKET", "ecommerce-lake")
        self.client = boto3.client(
            "s3", endpoint_url=os.getenv("S3_ENDPOINT", "http://seaweedfs:8333"),
            aws_access_key_id=required("AWS_ACCESS_KEY_ID"), aws_secret_access_key=required("AWS_SECRET_ACCESS_KEY"),
            region_name="us-east-1",
            config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                          request_checksum_calculation="when_required", response_checksum_validation="when_required",
                          retries={"max_attempts": 5, "mode": "standard"}),
        )

    def upload(self, file: Path, key: str):
        self.client.upload_file(str(file), self.bucket, key)

    def download(self, key: str, file: Path):
        file.parent.mkdir(parents=True, exist_ok=True)
        self.client.download_file(self.bucket, key, str(file))
        return file

    def put_json(self, key, value):
        self.client.put_object(Bucket=self.bucket, Key=key, Body=json.dumps(value, sort_keys=True).encode(), ContentType="application/json")

    def get_json(self, key):
        result = self.client.get_object(Bucket=self.bucket, Key=key)
        with result["Body"] as body:
            return json.load(body)


def session(name, streaming=False):
    from pyspark.sql import SparkSession
    builder = (
        SparkSession.builder.appName(name).master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
    )
    if streaming:
        builder = builder.config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2")
        builder = builder.config("spark.jars.ivy", os.getenv("SPARK_IVY_DIR", "/tmp/spark-ivy"))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def write_parquet(lake, frame, directory: Path, key: str):
    """A single object per modest-size table; deterministic key replaces on retry."""
    frame.coalesce(1).write.mode("overwrite").parquet(str(directory))
    parts = sorted(directory.glob("part-*.parquet"))
    if len(parts) != 1:
        raise RuntimeError(f"Expected a single Parquet file, got {len(parts)}")
    lake.upload(parts[0], key)
    return parts[0]
