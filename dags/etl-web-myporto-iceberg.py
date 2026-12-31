from contextlib import closing
from datetime import datetime, timedelta
import os

from airflow.sdk import DAG, Connection, task

ICEBERG_CONN_ID = "apache_iceberg_datalake_huggingface"

TABLES = {
    "Users": "dim_users",
    "Certificates": "fact_certificates",
    "Educations": "fact_educations",
    "Experiences": "fact_experiences",
    "Projects": "fact_projects",
    "About": "dim_about",
    "Jobdesk": "dim_jobdesk",
    "TechStack": "dim_techstack",
}


def extract_table(cursor, source):
    import pyarrow as pa

    # Gunakan tipe PostgreSQL agar skema tetap sama saat tabel kosong atau semua nilai NULL.
    types = {
        "integer": pa.int32(),
        "smallint": pa.int32(),
        "bigint": pa.int64(),
        "boolean": pa.bool_(),
        "text": pa.string(),
        "character varying": pa.string(),
        "character": pa.string(),
        "date": pa.date32(),
        "timestamp without time zone": pa.timestamp("us"),
        "timestamp with time zone": pa.timestamp("us", tz="UTC"),
    }
    cursor.execute(
        """
        SELECT table_name, column_name, data_type
        FROM information_schema.columns
        WHERE table_schema = 'public' AND lower(table_name) = lower(%s)
          AND lower(column_name) <> 'password'
        ORDER BY ordinal_position
        """,
        (source,),
    )
    columns = cursor.fetchall()
    if len({table for table, _, _ in columns}) != 1:
        raise ValueError(f"Tabel public.{source} tidak ditemukan atau ambigu")

    def quote(identifier):
        return '"' + identifier.replace('"', '""') + '"'

    fields = []
    for _, name, dtype in columns:
        if dtype not in types:
            raise ValueError(f"Tipe {dtype} belum didukung untuk {source}.{name}")
        fields.append(pa.field(name.lower(), types[dtype]))
    schema = pa.schema(fields)
    if len(set(schema.names)) != len(fields):
        raise ValueError(f"Nama kolom duplikat setelah diubah ke huruf kecil di {source}")

    projection = ", ".join(quote(name) for _, name, _ in columns)
    cursor.execute(f"SELECT {projection} FROM public.{quote(columns[0][0])}")
    rows = [
        {
            name: None if isinstance(value, str) and not value.strip() else value
            for name, value in zip(schema.names, row)
        }
        for row in cursor
    ]
    return pa.Table.from_pylist(rows, schema=schema)


@task
def load_iceberg(source, destination):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from pyiceberg.catalog import load_catalog

    connection = Connection.get(ICEBERG_CONN_ID)
    if connection.conn_type != "iceberg" or not connection.host:
        raise ValueError(f"Periksa tipe iceberg dan Catalog URI pada {ICEBERG_CONN_ID}")
    properties = dict(connection.extra_dejson or {})
    namespace = properties.pop("namespace", None) or os.environ.get(
        "MYPORTO_ICEBERG_NAMESPACE", "myporto"
    )
    properties.update(type="rest", uri=connection.host)
    if connection.login and connection.password:
        properties["credential"] = f"{connection.login}:{connection.password}"
    catalog = load_catalog(ICEBERG_CONN_ID, **properties)

    hook = PostgresHook(postgres_conn_id="1")
    with closing(hook.get_conn()) as conn, closing(conn.cursor()) as cursor:
        data = extract_table(cursor, source)

    identifier = f"{namespace}.{destination}"
    catalog.create_namespace_if_not_exists(namespace)
    table = catalog.create_table_if_not_exists(identifier, schema=data.schema)
    table.overwrite(data)
    print(f"{data.num_rows} baris dimuat ke Iceberg {identifier}")


with DAG(
    dag_id="myporto_postgres_to_iceberg_etl_V3",
    description="Snapshot harian PostgreSQL MyPorto ke Apache Iceberg",
    default_args={
        "owner": "sayid",
        "retries": 3,
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=30),
    },
    # Hindari waktu mulai yang sama dengan DAG BigQuery (@daily).
    schedule="30 0 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    tags=["etl", "postgres", "iceberg", "myporto"],
) as dag:
    loads = {
        source: load_iceberg.override(task_id=f"etl_{source.lower()}")(source, target)
        for source, target in TABLES.items()
    }
    loads["Users"] >> [job for source, job in loads.items() if source != "Users"]
