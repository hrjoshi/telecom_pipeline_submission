"""Rule-based quarantine for the silver layer.

The audit half of write-audit-publish: bronze rows are split into valid rows
(published to silver) and rejects (written with a `dq_reason`), so nothing is
dropped silently. Every threshold comes from `config`, shared with the GX suites.
"""
from pyspark.sql import DataFrame, functions as F

import config


def _rules(expected_date: str):
    """(reason_label, condition-marking-BAD-rows) pairs."""
    return [
        ("null_key",
         F.col("tower_id").isNull() | F.col("timestamp").isNull() | F.col("region").isNull()),
        # A day-D file must only publish day-D events. Cross-day rows are
        # quarantined, not moved, so each date partition stays owned by exactly
        # one file and nothing is lost to a later run's partition overwrite.
        ("out_of_expected_date",
         F.col("event_date").isNotNull() & (F.col("event_date") != F.lit(expected_date))),
        ("unknown_region",
         F.col("region").isNotNull() & ~F.col("region").isin(config.KNOWN_REGIONS)),
        ("signal_out_of_range",
         F.col("signal_strength").isNull()
         | ~F.col("signal_strength").between(config.SIGNAL_MIN, config.SIGNAL_MAX)),
        ("volume_out_of_range",
         F.col("data_volume_mb").isNull()
         | ~F.col("data_volume_mb").between(config.VOLUME_MIN, config.VOLUME_MAX)),
        ("volume_anomaly",
         F.col("data_volume_mb").isNotNull() & F.col("_lo").isNotNull()
         & ~F.col("data_volume_mb").between(F.col("_lo"), F.col("_hi"))),
    ]


def _with_anomaly_bounds(df: DataFrame) -> DataFrame:
    """Attach per-region IQR fences for data_volume_mb (far-outlier detection)."""
    fences = (
        df.filter(F.col("data_volume_mb").isNotNull())
        .groupBy("region")
        .agg(
            F.expr("percentile_approx(data_volume_mb, 0.25)").alias("_q1"),
            F.expr("percentile_approx(data_volume_mb, 0.75)").alias("_q3"),
        )
        .withColumn("_iqr", F.col("_q3") - F.col("_q1"))
        .select(
            "region",
            (F.col("_q1") - config.IQR_K * F.col("_iqr")).alias("_lo"),
            (F.col("_q3") + config.IQR_K * F.col("_iqr")).alias("_hi"),
        )
    )
    return df.join(fences, on="region", how="left")


def split(df: DataFrame, expected_date: str):
    """Return (valid_df, quarantined_df) for the file's declared day (YYYY-MM-DD).

    Quarantined rows carry a `dq_reason` naming the first failed rule; valid rows
    carry no extra columns.
    """
    df = _with_anomaly_bounds(df)

    # First matching reason wins, so each bad row gets exactly one label.
    reason = F.lit(None).cast("string")
    for label, cond in reversed(_rules(expected_date)):
        reason = F.when(cond, F.lit(label)).otherwise(reason)
    df = df.withColumn("dq_reason", reason).drop("_lo", "_hi")

    valid = df.filter(F.col("dq_reason").isNull()).drop("dq_reason")
    bad = df.filter(F.col("dq_reason").isNotNull())
    return valid, bad
