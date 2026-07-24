"""Paths and data-quality thresholds shared by the jobs, quarantine rules and GX suites.

Storage lives behind LAKE_ROOT: ./data locally, s3a://<bucket> in production — the
layer prefixes map 1:1 onto Iceberg tables, nothing else changes. Keep this module
free of heavy imports (no pyspark/pandas) so DQ tooling can import it cheaply.
"""
import os
from datetime import datetime, timezone

_PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))
LAKE_ROOT = os.environ.get("LAKE_ROOT", os.path.join(_PROJECT_ROOT, "data"))

# Raw landing zone — where daily CSVs arrive and the Airflow sensor watches. Kept
# separate from the curated lake (LAKE_ROOT) because raw is an ingestion drop-off.
# Local default: ./data/raw. Production: set RAW_ROOT=s3a://raw-telecom-network-data.
# The bronze read and the S3 sensor both derive from this, so they can never point
# at different objects.
RAW_ROOT = os.environ.get("RAW_ROOT", f"{LAKE_ROOT}/raw")

FILE_PREFIX = "network_metrics"  # network_metrics_YYYYMMDD.csv


def raw_csv_path(date_str: str) -> str:
    return f"{RAW_ROOT}/{FILE_PREFIX}_{date_str}.csv"


def raw_s3_location(date_str: str):
    """Split the raw object path into (bucket, key) for the Airflow S3 sensor.

    Meaningful when RAW_ROOT is an s3://… / s3a://… URI (production); the sensor
    then watches the exact object the bronze job reads. ``date_str`` may be an
    Airflow template such as ``{{ ds_nodash }}`` — it is preserved verbatim in the
    key for Airflow to render at run time.
    """
    path = raw_csv_path(date_str)
    if "://" in path:
        path = path.split("://", 1)[1]
    bucket, _, key = path.lstrip("/").partition("/")
    return bucket, key


def bronze_path(date_str: str) -> str:
    return f"{LAKE_ROOT}/bronze/{FILE_PREFIX}_{date_str}"


def silver_path() -> str:
    return f"{LAKE_ROOT}/silver/{FILE_PREFIX}"


def quarantine_path() -> str:
    return f"{LAKE_ROOT}/quarantine/{FILE_PREFIX}"


def gold_hourly_path() -> str:
    return f"{LAKE_ROOT}/gold/hourly_region_summary"


def gold_daily_path() -> str:
    return f"{LAKE_ROOT}/gold/daily_region_summary"


# Source contract: raw CSV columns, plus lineage added at bronze.
RAW_COLUMNS = ["tower_id", "region", "timestamp", "signal_strength", "data_volume_mb"]
BRONZE_COLUMNS = RAW_COLUMNS + ["ingestion_ts", "source_file"]

# DQ thresholds — defined once so quarantine rules and GX contracts cannot drift.
KNOWN_REGIONS = ["North", "South", "East", "West", "Central"]
SIGNAL_MIN, SIGNAL_MAX = -120.0, 0.0     # dBm: physically negative and bounded
VOLUME_MIN, VOLUME_MAX = 0.0, 100_000.0  # MB: generous cap to catch corrupt rows
IQR_K = 3.0             # per-region outlier fence: [Q1 - k*IQR, Q3 + k*IQR]
FRESHNESS_MOSTLY = 0.9  # bronze gate: >=90% of a day-D file must be day-D events


def day_unix_bounds(date_str: str):
    """(start, end) unix seconds for the UTC day named by YYYYMMDD."""
    day = datetime.strptime(date_str, "%Y%m%d").replace(tzinfo=timezone.utc)
    start = int(day.timestamp())
    return start, start + 86_400
