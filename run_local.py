"""Run the whole medallion pipeline locally — no Airflow, no Docker.

    python run_local.py                 # the provided sample day (20250723)
    python run_local.py 20250724        # another day
    python run_local.py 20250724 --keep-going   # don't halt on a DQ failure

Runs bronze -> DQ -> silver(+quarantine) -> DQ -> gold -> DQ+reconcile against
data/raw/network_metrics_<date>.csv, writing layers under ./data, validation
logs under ./logs and table samples under ./mock_views. Executes the same job
and validation functions as the Airflow DAG.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from jobs.common import get_spark
from jobs import ingest_bronze, process_silver, process_gold
from dq import gx_validate
import alerts
import config


class DQFailure(RuntimeError):
    pass


def export_views():
    """Write a small CSV sample + Iceberg-style DDL for each layer."""
    import pandas as pd

    views_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "mock_views")
    os.makedirs(views_dir, exist_ok=True)
    layers = {
        "bronze": (config.bronze_path("20250723"), 10),
        "silver": (config.silver_path(), 10),
        "gold_hourly": (config.gold_hourly_path(), 20),
        "gold_daily": (config.gold_daily_path(), 20),
        "quarantine": (config.quarantine_path(), 20),
    }
    sql_type = {"int32": "INT", "int64": "BIGINT", "float64": "DOUBLE",
                "object": "STRING", "datetime64[ns]": "TIMESTAMP", "bool": "BOOLEAN"}
    for name, (path, n) in layers.items():
        if not os.path.exists(path):
            continue
        df = pd.read_parquet(path).head(n)
        df.to_csv(os.path.join(views_dir, f"{name}_sample.csv"), index=False)
        cols = ",\n".join(
            f"    {c} {sql_type.get(str(dt), 'STRING')}" for c, dt in df.dtypes.items())
        with open(os.path.join(views_dir, f"{name}.sql"), "w") as f:
            f.write(f"-- Iceberg-style DDL for the {name} table (generated from real output)\n"
                    f"CREATE TABLE telecom.{name} (\n{cols}\n)\nUSING iceberg;\n")
    print(f"[views] exported mock table views -> {views_dir}")


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("-")]
    keep_going = "--keep-going" in sys.argv
    date_str = args[0] if args else "20250723"

    if not os.path.exists(config.raw_csv_path(date_str)):
        sys.exit(f"raw file not found: {config.raw_csv_path(date_str)}")

    def gate(ok, label):
        if not ok:
            print(f"!! DQ GATE FAILED at {label} — pipeline halts & alerts here.")
            alerts.emit(dag_id=f"telecom_local_{date_str}", task_id=f"dq_{label}")
            if not keep_going:
                raise DQFailure(label)

    spark = get_spark(f"pipeline_{date_str}")
    try:
        ingest_bronze.run(spark, date_str)
        gate(gx_validate.validate("bronze", date_str, config.bronze_path(date_str)), "bronze")

        process_silver.run(spark, date_str)
        gate(gx_validate.validate("silver", date_str, config.silver_path()), "silver")

        process_gold.run(spark, date_str)
        gate(gx_validate.validate("gold", date_str, config.gold_daily_path()), "gold")
        gate(gx_validate.reconcile_gold(date_str), "gold-reconciliation")

        export_views()
        print(f"PIPELINE OK for {date_str}. Layers under ./data, logs under ./logs.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
