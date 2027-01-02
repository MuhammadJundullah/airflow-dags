from contextlib import closing
from datetime import datetime, timedelta
import logging
from time import sleep

from airflow.sdk import DAG, Connection, task
from airflow.sdk.exceptions import AirflowFailException, AirflowNotFoundException

ICEBERG_CONN_ID = "apache_iceberg_datalake_huggingface"

BRONZE_NAMESPACE = "bronze"
AUDIT_DATES = ("created_at", "updated_at")

TABLES = {
    "Users": "dim_users",
    "Certificates": "fact_certificates",
    "Educations": "fact_educations",
    "Experiences": "fact_experiences",
    "Projects": "fact_projects",
    "BlogPost": "fact_blog_posts",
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
    expressions = []
    audit = {}
    for _, name, dtype in columns:
        if dtype not in types:
            raise ValueError(f"Tipe {dtype} belum didukung untuk {source}.{name}")
        expression = quote(name)
        arrow_type = types[dtype]
        if name.lower() in AUDIT_DATES:
            audit[name.lower()] = expression
            # Prisma stores naive timestamps in UTC. Convert to WIB before dropping time.
            if dtype == "timestamp without time zone":
                expression += " AT TIME ZONE 'UTC'"
            if dtype.startswith("timestamp"):
                expression += " AT TIME ZONE 'Asia/Jakarta'"
            expression = f"to_char({expression}, 'DD/MM/YYYY')"
            arrow_type = pa.string()
        expressions.append(expression)
        fields.append(pa.field(name.lower(), arrow_type))
    if all(key in audit for key in AUDIT_DATES):
        created, updated = (audit[key] for key in AUDIT_DATES)
        expressions.append(f"{updated} IS NOT NULL AND ({created} IS NULL OR {updated} > {created})")
        fields.append(pa.field("was_edited", pa.bool_()))
    schema = pa.schema(fields)
    if len(set(schema.names)) != len(fields):
        raise ValueError(f"Nama kolom duplikat setelah diubah ke huruf kecil di {source}")

    projection = ", ".join(expressions)
    cursor.execute(f"SELECT {projection} FROM public.{quote(columns[0][0])}")
    rows = [
        {
            name: None if isinstance(value, str) and not value.strip() else value
            for name, value in zip(schema.names, row)
        }
        for row in cursor
    ]
    return pa.Table.from_pylist(rows, schema=schema)


def overwrite_bronze(table, data):
    from pyiceberg.types import BooleanType, DateType, StringType, TimestampType, TimestamptzType

    existing = {field.name: field.field_type for field in table.schema().fields}
    # Iceberg cannot promote a timestamp to string. Replace its field ID and
    # the full snapshot in one commit so readers never see half-migrated data.
    with table.transaction() as tx:
        with tx.update_schema() as schema:
            for name in AUDIT_DATES:
                if name not in data.column_names or isinstance(existing.get(name), StringType):
                    continue
                if name in existing:
                    if not isinstance(existing[name], (TimestampType, TimestamptzType, DateType)):
                        raise ValueError(f"Tipe tanggal tidak didukung: {name} {existing[name]}")
                    schema.delete_column(name)
                schema.add_column(name, StringType())
            if "was_edited" in data.column_names and "was_edited" not in existing:
                schema.add_column("was_edited", BooleanType())
        tx.overwrite(data)


def get_iceberg_connection():
    # Ulangi hanya pencarian koneksi, sebelum membaca data atau menulis snapshot.
    for delay in (5, 10, None):
        try:
            return Connection.get(ICEBERG_CONN_ID)
        except AirflowNotFoundException:
            if delay is None:
                logging.error(
                    "Worker tidak menemukan %s setelah 3 percobaan. Periksa Admin > "
                    "Connections dan log Execution API Airflow.", ICEBERG_CONN_ID,
                )
                raise
            logging.warning("Koneksi %s belum tersedia, coba lagi dalam %s detik.",
                            ICEBERG_CONN_ID, delay)
            sleep(delay)


def catalog_config(connection):
    if connection.conn_type != "iceberg" or not connection.host:
        raise ValueError(f"Periksa tipe iceberg dan Catalog URI pada {ICEBERG_CONN_ID}")
    properties = dict(connection.extra_dejson or {})
    # Koneksi bisa dipakai DAG lain. Tujuan DAG ini selalu di bronze.
    properties.pop("namespace", None)
    properties.update(type="rest", uri=connection.host)
    # Kunci HFAK hanya untuk gateway S3 Hugging Face, jangan kirim sebagai OAuth Railway.
    if (connection.login or "").startswith("HFAK"):
        if not connection.password:
            raise AirflowFailException("Lengkapi Secret Access Key S3 di Client Secret.")
        properties.update({
            "s3.endpoint": "https://sayidj.s3.hf.co",
            "s3.region": "us-east-1",
            "s3.force-virtual-addressing": "false",
            "s3.access-key-id": connection.login,
            "s3.secret-access-key": connection.password,
        })
    elif connection.login and connection.password:
        properties["credential"] = f"{connection.login}:{connection.password}"
    return properties


@task
def load_iceberg(source, destination):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from pyiceberg.catalog import load_catalog

    properties = catalog_config(get_iceberg_connection())
    catalog = load_catalog(ICEBERG_CONN_ID, **properties)

    identifier = f"{BRONZE_NAMESPACE}.{destination}"
    catalog.create_namespace_if_not_exists(BRONZE_NAMESPACE)
    hook = PostgresHook(postgres_conn_id="1")
    with closing(hook.get_conn()) as conn, closing(conn.cursor()) as cursor:
        data = extract_table(cursor, source)

    table = catalog.create_table_if_not_exists(identifier, schema=data.schema)
    if properties.get("s3.access-key-id", "").startswith("HFAK"):
        if table.io.properties.get("s3.endpoint") != properties["s3.endpoint"]:
            raise AirflowFailException("Endpoint S3 dari katalog berbeda dari koneksi Airflow.")
    try:
        overwrite_bronze(table, data)
    except OSError as exc:
        if "ACCESS_DENIED" not in str(exc) and "AccessDenied" not in str(exc):
            raise
        raise AirflowFailException(
            f"Akses S3 ditolak untuk {identifier}. Periksa kunci S3 dan izin tulis "
            f"bucket di koneksi {ICEBERG_CONN_ID}."
        ) from exc
    print(f"{data.num_rows} baris dimuat ke Iceberg {identifier}")


with DAG(
    dag_id="myporto_postgres_to_iceberg_etl_V4",
    description="Snapshot harian PostgreSQL MyPorto ke layer bronze Apache Iceberg",
    default_args={
        "owner": "sayid",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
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
