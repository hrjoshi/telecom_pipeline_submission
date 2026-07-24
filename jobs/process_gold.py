"""Gold: hourly and daily region summaries for the operations report.

Both marts are partitioned by event_date (one partition appended per run).
Averages are rounded for reporting; totals are exact.
"""
from datetime import datetime

from pyspark.sql import functions as F

from jobs.common import run_cli
import config


def _summarise(df, keys):
    return df.groupBy(*keys).agg(
        F.round(F.sum("data_volume_mb"), 2).alias("total_data_volume_mb"),
        F.round(F.avg("signal_strength"), 2).alias("avg_signal_strength"),
        F.count("*").alias("record_count"),
    )


def run(spark, date_str: str):
    event_date = datetime.strptime(date_str, "%Y%m%d").strftime("%Y-%m-%d")
    silver = spark.read.parquet(config.silver_path()).filter(F.col("event_date") == event_date)

    hourly = _summarise(silver, ["region", "event_date", "event_hour"])
    daily = _summarise(silver, ["region", "event_date"])

    hourly.write.mode("overwrite").partitionBy("event_date").parquet(config.gold_hourly_path())
    daily.write.mode("overwrite").partitionBy("event_date").parquet(config.gold_daily_path())
    print(f"[gold] hourly rows={hourly.count()} daily rows={daily.count()}")


if __name__ == "__main__":
    run_cli(run, "gold")
