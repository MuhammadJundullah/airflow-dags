"""Orchestrate remote Spark SQL only. Keep the DAG ID used by BigQuery."""
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.sdk import DAG, literal
from myporto_layers import DBT_DAG_ID


def bronze_date(logical_date, dag_run):
    # Manual triggers should also wait for the most recent scheduled Bronze run.
    if dag_run.run_type != "manual":
        return logical_date
    when = dag_run.run_after.astimezone(timezone.utc)
    scheduled = when.replace(hour=0, minute=30, second=0, microsecond=0)
    return scheduled if scheduled <= when else scheduled - timedelta(days=1)


def build(layer):
    script = Path(__file__).resolve().parents[1] / "spark" / "build.sh"
    return BashOperator(
        task_id=f"build_{layer}",
        bash_command='exec bash "$SPARK_BUILD_SCRIPT" "$DBT_LAYER"',
        env={
            "SPARK_BUILD_SCRIPT": literal(str(script)),
            "DBT_LAYER": layer,
        },
        append_env=True,
        do_xcom_push=False,
        skip_on_exit_code=None,
        execution_timeout=timedelta(minutes=45),
        retries=2,
        retry_delay=timedelta(minutes=2),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=5),
    )


with DAG(
    dag_id=DBT_DAG_ID,
    schedule="30 0 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=3),
    tags=["myporto", "iceberg", "dbt", "spark"],
) as dag:
    wait = ExternalTaskSensor(
        task_id="wait_for_bronze",
        external_dag_id="myporto_postgres_to_iceberg_etl_V4",
        execution_date_fn=bronze_date,
        allowed_states=["success"],
        failed_states=["failed"],
        mode="reschedule",
        poke_interval=60,
        timeout=7200,
        execution_timeout=timedelta(minutes=3),
        retries=1,
        retry_delay=timedelta(minutes=1),
    )
    wait >> build("silver") >> build("gold")
