"""Daily batch for the transit track: planned vs. actual rides of the busiest lines.

    load_pings ──▶ extract_plan_actual ──▶ spark_batch_etl ──▶ data_quality

    load_pings           landing NDJSON (written by the stream) -> Mongo raw.vehicle_pings
    extract_plan_actual  OpenBus GTFS/SIRI rides, stops & routes -> Mongo raw zone
    spark_batch_etl      Mongo -> MinIO Parquet (silver/gold) + Postgres star schema
    data_quality         8 reconciliation and sanity checks on the warehouse

Runs at 07:00 Israel time for the service day that just ended (`ds`), after the ~04:00
night tail and OpenBus Stride's overnight GTFS-SIRI matching job finish. To process another
day - e.g. a historical backfill - trigger with config {"service_date": "YYYY-MM-DD"}.
Every task is idempotent, so retries and re-runs of a day are safe.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

PROJECT = "/opt/airflow/project"
SERVICE_DATE = "{{ params.service_date or ds }}"


def step(task_id: str, command: str, **kwargs) -> BashOperator:  # type: ignore[no-untyped-def]
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd {PROJECT} && {command} --date {SERVICE_DATE}",
        **kwargs,
    )


with DAG(
    dag_id="transit_daily_batch",
    description="OpenBus plan vs. actual -> Mongo -> Spark -> MinIO + Postgres star schema",
    schedule="0 7 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Jerusalem"),
    catchup=False,
    max_active_runs=1,
    params={
        "service_date": Param(
            "",
            type="string",
            description="Override the service date (YYYY-MM-DD); empty = the scheduled day",
        )
    },
    default_args={
        "owner": "data-pipeline-poc",
        "retries": 2,
        "retry_delay": timedelta(minutes=3),
        "execution_timeout": timedelta(minutes=45),
    },
    tags=["transit", "batch", "spark"],
    doc_md=__doc__,
) as dag:
    load_pings = step("load_pings", "python -m batch.cli load-pings")

    # The public API is slow and rate-limited: one extract at a time across all runs.
    extract = step("extract_plan_actual", "python -m batch.cli extract", pool="openbus_api")

    spark_etl = step(
        "spark_batch_etl",
        "python -m spark_jobs.batch_etl",
        execution_timeout=timedelta(minutes=30),
    )

    quality = step("data_quality", "python -m batch.cli check", retries=0)

    load_pings >> extract >> spark_etl >> quality
