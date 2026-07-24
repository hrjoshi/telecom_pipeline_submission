"""Silver: type, clean, deduplicate — the trustworthy analytics base table.

Rows failing a quarantine rule are written to the quarantine table with a
`dq_reason`, never silently dropped. Output is partitioned by event_date, region
so downstream reads prune to a single day/region.
"""
import os
from datetime import datetime

from pyspark.sql import functions as F

from jobs.common import run_cli
from dq import quarantine
import config

SILVER_COLUMNS = [
    "tower_id", "region", "timestamp", "event_ts", "event_date", "event_hour",
    "signal_strength", "data_volume_mb", "ingestion_ts", "source_file",
]
LOGS_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "logs")


def run(spark, date_str: str):
    bronze = spark.read.parquet(config.bronze_path(date_str))
    rows_in = bronze.count()

    typed = (
        bronze
        .withColumn("event_ts", F.to_timestamp(F.from_unixtime("timestamp")))
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumn("event_hour", F.date_trunc("hour", F.col("event_ts")))
    )

    # Rows outside the file's declared day are quarantined, not moved or lost.
    expected_date = datetime.strptime(date_str, "%Y%m%d").strftime("%Y-%m-%d")
    valid, bad = quarantine.split(typed, expected_date)
    valid = valid.dropDuplicates(["tower_id", "timestamp"])

    (valid.select(*SILVER_COLUMNS)
     .write.mode("overwrite").partitionBy("event_date", "region")
     .parquet(config.silver_path()))

    rows_out, rows_bad = valid.count(), bad.count()
    print(f"[silver] rows_in={rows_in} published={rows_out} quarantined={rows_bad}")
    if rows_bad:
        (bad.withColumn("event_date", F.lit(date_str))
         .write.mode("overwrite").partitionBy("event_date")
         .parquet(config.quarantine_path()))
        _log_rejects(date_str, rows_in, rows_out, rows_bad, bad)


def _log_rejects(date_str, rows_in, rows_out, rows_bad, bad):
    breakdown = {r["dq_reason"]: r["n"] for r in
                 bad.groupBy("dq_reason").agg(F.count("*").alias("n")).collect()}
    print(f"[silver] quarantine breakdown: {breakdown}")

    lines = [f"[silver] QUARANTINE for {date_str}: "
             f"rows_in={rows_in} published={rows_out} quarantined={rows_bad}",
             f"    breakdown={breakdown}",
             "    handling: rejected rows written to quarantine table with dq_reason; "
             "valid rows published to silver"]
    for r in bad.select("tower_id", "region", "signal_strength",
                        "data_volume_mb", "dq_reason").limit(5).collect():
        lines.append(f"    reject: tower_id={r['tower_id']} region={r['region']} "
                     f"signal={r['signal_strength']} volume={r['data_volume_mb']} "
                     f"-> {r['dq_reason']}")
    os.makedirs(LOGS_DIR, exist_ok=True)
    with open(os.path.join(LOGS_DIR, f"validation_{date_str}.log"), "a") as f:
        f.write("\n".join(lines) + "\n")


if __name__ == "__main__":
    run_cli(run, "silver")
