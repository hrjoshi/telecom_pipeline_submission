"""Spark session and source schema shared by all layer jobs."""
import os
import sys

# Repo root on path so `import config` works from any launcher.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType, LongType, DoubleType,
)

# Explicit schema for the raw CSV — never infer types on ingest.
RAW_SCHEMA = StructType([
    StructField("tower_id", IntegerType(), True),
    StructField("region", StringType(), True),
    StructField("timestamp", LongType(), True),
    StructField("signal_strength", DoubleType(), True),
    StructField("data_volume_mb", DoubleType(), True),
])

# Read-time schema: the source contract plus Spark's corrupt-record capture column.
# Built as a new StructType — StructType.add() would mutate RAW_SCHEMA in place.
CSV_READ_SCHEMA = StructType(RAW_SCHEMA.fields + [StructField("_corrupt_record", StringType(), True)])


def get_spark(app_name: str) -> SparkSession:
    # Pin workers to the driver's interpreter — a minor-version mismatch aborts jobs.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    return (
        SparkSession.builder
        .appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        # UTC session so from_unixtime is deterministic wherever the job runs.
        .config("spark.sql.session.timeZone", "UTC")
        # Re-running a date replaces only that date's partitions (idempotent).
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def run_cli(job, name: str):
    """spark-submit entrypoint: `python -m jobs.<job> YYYYMMDD`."""
    date_str = sys.argv[1]
    spark = get_spark(f"{name}_{date_str}")
    try:
        job(spark, date_str)
    finally:
        spark.stop()
