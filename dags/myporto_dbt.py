from datetime import datetime, timedelta, timezone

from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.sdk import DAG, Connection, get_current_context, task


@task.branch
def select_input():
    # Manual runs rebuild from the current snapshots without waiting for a cron run.
    if get_current_context()["dag_run"].run_type == "manual":
        return "use_current_bronze"
    return "wait_for_bronze"


@task
def transform(layer):
    from myporto_layers import CONNECTION, catalog_properties, run_layer
    from pyiceberg.catalog import load_catalog

    props = catalog_properties(Connection.get(CONNECTION))
    run_layer(load_catalog(CONNECTION, **props), layer, props)


with DAG(
    dag_id="myporto_dbt_iceberg_V2",
    schedule="30 0 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["myporto", "iceberg", "dbt", "duckdb"],
) as dag:
    from airflow.providers.standard.operators.empty import EmptyOperator

    wait = ExternalTaskSensor(
        task_id="wait_for_bronze",
        external_dag_id="myporto_postgres_to_iceberg_etl_V4",
        failed_states=["failed"],
        mode="reschedule",
        poke_interval=60,
        timeout=7200,
    )
    current = EmptyOperator(task_id="use_current_bronze")
    silver = transform.override(
        task_id="build_silver", trigger_rule="none_failed_min_one_success"
    )("silver")
    gold = transform.override(task_id="build_gold")("gold")
    select_input() >> [wait, current] >> silver >> gold
