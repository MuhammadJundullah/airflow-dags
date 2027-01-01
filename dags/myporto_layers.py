"""Stage Iceberg snapshots for dbt, then publish only tested models."""
import logging
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory

CONNECTION = "apache_iceberg_datalake_huggingface"
PROJECT = Path(os.environ.get("MYPORTO_DBT_PROJECT_DIR", "/opt/airflow/dbt/myporto"))
SILVER = (
    "dim_users", "dim_about", "dim_techstack", "dim_jobdesk",
    "fact_projects", "fact_certificates", "fact_educations", "fact_experiences",
)
LAYERS = {
    "silver": ("bronze", SILVER),
    "gold": ("silver", (
        "portfolio_summary", "mart_portfolio", "mart_user_engagement",
        "mart_traffic", "mart_technology",
    )),
}


def catalog_properties(conn):
    if conn.conn_type != "iceberg" or not conn.host:
        raise ValueError(f"Periksa tipe dan URI koneksi {CONNECTION}")
    props = dict(conn.extra_dejson or {})
    props.pop("namespace", None)
    props.update(type="rest", uri=conn.host)
    # Match the Bronze DAG. HFAK is an S3 key, not an OAuth client ID.
    if (conn.login or "").startswith("HFAK"):
        if not conn.password:
            raise ValueError("Secret Access Key S3 belum diisi")
        props.update({
            "s3.endpoint": "https://sayidj.s3.hf.co",
            "s3.region": "us-east-1",
            "s3.force-virtual-addressing": "false",
            "s3.access-key-id": conn.login,
            "s3.secret-access-key": conn.password,
        })
    elif conn.login and conn.password:
        props["credential"] = f"{conn.login}:{conn.password}"
    return props


def run_layer(catalog, layer, props):
    import pyarrow as pa
    import pyarrow.parquet as pq

    def check_endpoint(table):
        if str(props.get("s3.access-key-id", "")).startswith("HFAK"):
            if table.io.properties.get("s3.endpoint") != props["s3.endpoint"]:
                raise ValueError("Endpoint S3 berbeda dari koneksi Airflow")

    def load_table(identifier):
        table = catalog.load_table(identifier)
        check_endpoint(table)
        return table

    source, outputs = LAYERS[layer]
    with TemporaryDirectory(prefix=f"myporto-{layer}-") as tmp:
        work = Path(tmp) / "project"
        shutil.copytree(PROJECT, work)
        (work / "input").mkdir()
        (work / "output").mkdir()
        for name in SILVER:
            table = load_table(f"{source}.{name}")
            data = table.scan().to_arrow()
            if name == "fact_projects" and "featured" not in data.column_names:
                # Older snapshots lack the flag. Preserve unknown values in silver.
                logging.warning("%s.fact_projects lacks featured; staging NULL booleans", source)
                data = data.append_column("featured", pa.nulls(data.num_rows, type=pa.bool_()))
            pq.write_table(data, work / "input" / f"{name}.parquet")
            del data

        if layer == "gold":
            # Silver omits timestamps. Read just the ownership and activity fields.
            activity = []
            columns = ("owner_id", "created_at", "updated_at")
            for name in ("dim_about", "dim_techstack", "fact_projects",
                         "fact_certificates", "fact_experiences"):
                table = load_table(f"bronze.{name}")
                rows = table.scan(selected_fields=columns).to_arrow()
                activity.append(rows.select(columns))
            pq.write_table(pa.concat_tables(activity), work / "input" / "activity.parquet")

            logs = load_table("bronze.app_logs")
            fields = ("event_timestamp", "service", "environment", "trace_id",
                      "method", "path", "message", "kafka_topic", "kafka_partition", "kafka_offset")
            with logs.scan(selected_fields=fields).to_arrow_batch_reader() as batches:
                with pq.ParquetWriter(work / "input" / "app_logs.parquet", batches.schema) as writer:
                    for batch in batches:
                        writer.write_batch(batch)

        subprocess.run(
            [os.environ.get("MYPORTO_DBT_BIN", "/opt/airflow/dbt-venv/bin/dbt"),
             "build", "--select", f"tag:{layer}", "--profiles-dir", "."],
            check=True, cwd=work,
            env={"PATH": os.environ["PATH"], "HOME": tmp, "TZ": "UTC",
                 "DBT_SEND_ANONYMOUS_USAGE_STATS": "false", "DBT_VERSION_CHECK": "false"},
        )
        files = {name: work / "output" / f"{name}.parquet" for name in outputs}
        schemas = {name: pq.read_schema(path) for name, path in files.items()}
        catalog.create_namespace_if_not_exists(layer)
        for name, path in files.items():
            identifier = f"{layer}.{name}"
            table = catalog.create_table_if_not_exists(identifier, schema=schemas[name])
            check_endpoint(table)
            data = pq.read_table(path)
            table.overwrite(data)
            logging.info("Loaded %s rows into %s", data.num_rows, identifier)
