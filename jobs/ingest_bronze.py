"""Bronze: land the raw daily CSV as-is, with lineage.

No cleaning here — bronze is the immutable replay point; all filtering happens at
silver. `ingestion_ts` derives from the run date (not now()) and malformed rows are
captured rather than coerced, so re-running a backfill is byte-identical.
"""
from pyspark.sql import functions as F

from jobs.common import run_cli, CSV_READ_SCHEMA
import config


def run(spark, date_str: str):
    df = (
        spark.read
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(CSV_READ_SCHEMA)
        .csv(config.raw_csv_path(date_str))
    )

    corrupt = df.filter(F.col("_corrupt_record").isNotNull()).count()
    if corrupt:
        print(f"[bronze] WARNING: {corrupt} malformed CSV row(s) captured")

    bronze = (
        df.drop("_corrupt_record")
        .withColumn("ingestion_ts", F.to_timestamp(F.lit(date_str), "yyyyMMdd"))
        .withColumn("source_file", F.lit(f"{config.FILE_PREFIX}_{date_str}.csv"))
    )
    out = config.bronze_path(date_str)
    bronze.write.mode("overwrite").parquet(out)
    print(f"[bronze] wrote {bronze.count()} rows -> {out}")


if __name__ == "__main__":
    run_cli(run, "bronze")
