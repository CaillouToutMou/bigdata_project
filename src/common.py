"""Shared helpers: paths, logging and the SparkSession builder.

All paths derive from two environment variables:
  PROJECT_BASE  root of the data lake, default s3a://$KUBERNETES_NAMESPACE/bigdata_project
  F1DB_VERSION  release tag of the raw data, default v2026.23.0
Set PROJECT_BASE=file:///tmp/bigdata_project to run the pipeline without S3.
"""

import os
import sys
import time
from datetime import datetime, timezone

F1DB_VERSION = os.environ.get("F1DB_VERSION", "v2026.23.0")
NAMESPACE = os.environ.get("KUBERNETES_NAMESPACE", "local")
PROJECT_BASE = os.environ.get(
    "PROJECT_BASE", f"s3a://{NAMESPACE}/bigdata_project"
).rstrip("/")

BRONZE = f"{PROJECT_BASE}/bronze/f1db/{F1DB_VERSION}"
SILVER = f"{PROJECT_BASE}/silver"
GOLD = f"{PROJECT_BASE}/gold"

RAW_FILES = {
    "results": "f1db-races-race-results.csv",
    "races": "f1db-races.csv",
    "drivers": "f1db-drivers.csv",
}


def log(msg: str) -> None:
    """Timestamped log line that also names the namespace, for the evidence screenshots."""
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"[{ts}] [{NAMESPACE}] {msg}", flush=True)


class Timer:
    def __init__(self, label: str):
        self.label = label

    def __enter__(self):
        self.t0 = time.perf_counter()
        return self

    def __exit__(self, *exc):
        self.seconds = time.perf_counter() - self.t0
        log(f"{self.label}: {self.seconds:.2f} s")


def spark_session(app_name: str):
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
        # 4.6 MB of input: the default 200 shuffle partitions would be pure overhead
        .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "4"))
    )
    if PROJECT_BASE.startswith("s3a://"):
        endpoint = os.environ.get("AWS_S3_ENDPOINT")
        if not endpoint:
            sys.exit("AWS_S3_ENDPOINT is not set: run this inside the Onyxia service")
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", f"https://{endpoint}")
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            )
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
        if os.environ.get("HADOOP_AWS_PACKAGE"):
            builder = builder.config("spark.jars.packages", os.environ["HADOOP_AWS_PACKAGE"])
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    log(f"Spark {spark.version} started, master={spark.sparkContext.master}, base={PROJECT_BASE}")
    return spark
