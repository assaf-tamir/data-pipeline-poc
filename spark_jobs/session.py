"""SparkSession factory shared by the batch and streaming jobs.

All endpoints come from environment variables (set in docker-compose), so the same code
runs on the standalone cluster (`SPARK_MASTER=spark://spark-master:7077`) or locally in
tests (`local[*]`). Connector jars are baked into the images (docker/Dockerfile.spark).
"""

from __future__ import annotations

import os

from pyspark.sql import SparkSession


def env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def build_session(app_name: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master(env("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
        # Overwrite only the partitions a run writes (one service date), not the whole table.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.shuffle.partitions", env("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.cores.max", env("SPARK_CORES_MAX", "1"))
        .config("spark.executor.memory", env("SPARK_EXECUTOR_MEMORY", "1g"))
        # MongoDB raw zone
        .config("spark.mongodb.read.connection.uri", env("MONGO_URI", "mongodb://localhost"))
        # MinIO data lake over the S3A connector
        .config("spark.hadoop.fs.s3a.endpoint", env("S3_ENDPOINT", "http://minio:9000"))
        .config("spark.hadoop.fs.s3a.access.key", env("S3_ACCESS_KEY", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", env("S3_SECRET_KEY", "minioadmin"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    # Executors on the worker connect back to the driver; inside Docker the driver must
    # advertise its service name, not the container id.
    driver_host = os.environ.get("SPARK_DRIVER_HOST")
    if driver_host:
        builder = builder.config("spark.driver.host", driver_host).config(
            "spark.driver.bindAddress", "0.0.0.0"
        )
    return builder.getOrCreate()
