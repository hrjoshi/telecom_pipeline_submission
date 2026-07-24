"""Airflow 3.x DAG for the telecom medallion pipeline.

Wires together the same job and validation functions that run_local.py calls, so
local and scheduled runs execute identical logic. 

The sensor watches the raw S3 bucket; jobs read/write via LAKE_ROOT (s3a://... in the Airflow environment). 
DQ is enforced between layers — a failed gate fails the task, which fires
on_failure_callback -> notify_failure (alerts.py). 

FOR PRODUCTION, LARGE-SCALE USE:  swap the PythonOperator
transforms for SparkSubmitOperator; each job module has a spark-submit __main__.
"""
import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.exceptions import AirflowException

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from jobs.common import get_spark          # noqa: E402
from jobs import ingest_bronze, process_silver, process_gold  # noqa: E402
from dq import gx_validate                 # noqa: E402
import config                              # noqa: E402
from alerts import notify_failure          # noqa: E402

default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": notify_failure,
}


def _run_spark_job(job_module, ds_nodash):
    spark = get_spark(f"{job_module.__name__}_{ds_nodash}")
    try:
        job_module.run(spark, ds_nodash)
    finally:
        spark.stop()


def _dq_gate(layer, **context):
    ds_nodash = context["ds_nodash"]
    path = {"bronze": config.bronze_path(ds_nodash),
            "silver": config.silver_path(),
            "gold": config.gold_daily_path()}[layer]
    if not gx_validate.validate(layer, ds_nodash, path):
        raise AirflowException(f"DQ gate failed for {layer} on {ds_nodash}")


def _reconcile(**context):
    if not gx_validate.reconcile_gold(context["ds_nodash"]):
        raise AirflowException(f"Gold reconciliation failed on {context['ds_nodash']}")


with DAG(
    dag_id="telecom_medallion_dq_pipeline",
    default_args=default_args,
    description="S3 -> bronze -> silver(+quarantine) -> gold, GX-gated at every layer",
    schedule="@daily",
    start_date=datetime(2025, 7, 23),
    catchup=False,
    max_active_runs=1,
    tags=["telecom", "medallion", "data-quality"],
) as dag:

    ds = "{{ ds_nodash }}"

    # Sensor and bronze read both derive the raw object from config.RAW_ROOT, so a
    # deploy configures the landing bucket in exactly one place (RAW_ROOT env var).
    raw_bucket, raw_key = config.raw_s3_location(ds)

    wait_for_file = S3KeySensor(
        task_id="wait_for_daily_csv",
        bucket_name=raw_bucket,
        bucket_key=raw_key,
        poke_interval=60,
        timeout=6 * 3600,   # freshness SLA: file must land within 6h
        mode="reschedule",  # release the worker slot while waiting
    )

    prev = wait_for_file
    for layer, job in [("bronze", ingest_bronze),
                       ("silver", process_silver),
                       ("gold", process_gold)]:
        transform = PythonOperator(
            task_id=f"process_{layer}",
            python_callable=_run_spark_job,
            op_args=[job, ds],
        )
        gate = PythonOperator(
            task_id=f"dq_{layer}",
            python_callable=_dq_gate,
            op_kwargs={"layer": layer},
        )
        prev >> transform >> gate
        prev = gate

    prev >> PythonOperator(task_id="dq_gold_reconciliation", python_callable=_reconcile)
