"""Publish the daily MyPorto Iceberg snapshots to BigQuery analytics."""
import logging
from contextlib import closing
from datetime import timedelta
from tempfile import TemporaryFile

import pendulum
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.sdk import DAG, Connection, get_current_context, task
from myporto_layers import DBT_DAG_ID

PROJECT_ID = "project-6b44e885-577a-4e5b-82a"
DATASET = f"{PROJECT_ID}.Analytics"


def get_dataset(client, bigquery):
    from google.api_core.exceptions import NotFound

    try:
        return client.get_dataset(DATASET)
    except NotFound:
        dataset = bigquery.Dataset(DATASET)
        dataset.location = client.get_dataset(f"{PROJECT_ID}.MyDataset").location
        return client.create_dataset(dataset, exists_ok=True)


def publish_layer(catalog, client, dataset, bigquery, layer, names, props):
    import pyarrow.parquet as pq

    for name in names:
        source = f"{layer}.{name}"
        destination = f"{DATASET}.{layer}_{name}"
        table = catalog.load_table(source)
        if str(props.get("s3.access-key-id", "")).startswith("HFAK"):
            if table.io.properties.get("s3.endpoint") != props["s3.endpoint"]:
                raise ValueError(f"Endpoint S3 tidak sesuai untuk {source}")
        if table.current_snapshot() is None:
            raise ValueError(f"{source} belum punya snapshot")
        # Replace each table only when BigQuery successfully loads the Parquet file.
        config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )
        with TemporaryFile() as parquet:
            row_count = 0
            with table.scan().to_arrow_batch_reader() as batches:
                if any(column.lower() == "password" for column in batches.schema.names):
                    raise ValueError(f"Ekspor {source} dibatalkan karena ada kolom password")
                with pq.ParquetWriter(parquet, batches.schema) as writer:
                    for batch in batches:
                        writer.write_batch(batch)
                        row_count += batch.num_rows
            job = client.load_table_from_file(
                parquet, destination, rewind=True, job_config=config, location=dataset.location
            )
            job.result()
        if job.output_rows != row_count:
            raise ValueError(f"{destination}: {job.output_rows} dari {row_count} baris")
        logging.info("%s -> %s (%d baris)", source, destination, row_count)


@task.branch
def select_input():
    if get_current_context()["dag_run"].run_type == "manual":
        return "export_bronze"
    return "wait_for_dbt"


@task
def export(layer):
    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
    from google.cloud import bigquery
    from myporto_layers import CONNECTION, LAYERS, SILVER, catalog_properties
    from pyiceberg.catalog import load_catalog

    props = catalog_properties(Connection.get(CONNECTION))
    catalog = load_catalog(CONNECTION, **props)
    # Keep raw application logs in Iceberg. Export traffic aggregates via Gold.
    names = SILVER if layer == "bronze" else LAYERS[layer][1]
    hook = BigQueryHook(gcp_conn_id="2", use_legacy_sql=False)
    with closing(hook.get_client(project_id=PROJECT_ID)) as client:
        dataset = get_dataset(client, bigquery)
        publish_layer(catalog, client, dataset, bigquery, layer, names, props)


with DAG(
    dag_id="myporto_iceberg_to_bigquery_analytics_V3",
    schedule="0 8 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Jakarta"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "sayid", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["myporto", "iceberg", "bigquery", "analytics"],
) as dag:
    wait = ExternalTaskSensor(
        task_id="wait_for_dbt",
        external_dag_id=DBT_DAG_ID,
        execution_delta=timedelta(minutes=30),  # 08:00 WIB -> 00:30 UTC
        failed_states=["failed"],
        mode="reschedule",
        poke_interval=60,
        timeout=10800,
        retries=0,
    )
    bronze = export.override(
        task_id="export_bronze", trigger_rule="none_failed_min_one_success"
    )("bronze")
    silver = export.override(task_id="export_silver")("silver")
    gold = export.override(task_id="export_gold")("gold")
    route = select_input()
    route >> wait >> bronze >> silver >> gold
    route >> bronze
