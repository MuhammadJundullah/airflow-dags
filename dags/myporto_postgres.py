"""PostgreSQL source shared by both MyPorto ingestion DAGs."""
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk.exceptions import AirflowFailException

POSTGRES_CONN_ID = "prisma_postgresql_database"


def source_hook(source):
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    if source != "BlogPost":
        return hook

    # information_schema hides tables the connected role cannot access.
    database, role, exists, readable = hook.get_first("""
        SELECT current_database(), current_user, c.oid IS NOT NULL,
               has_table_privilege(c.oid, 'SELECT')
        FROM (SELECT to_regclass('public."BlogPost"') AS oid) c
    """)
    details = f"Connection {POSTGRES_CONN_ID}, database {database}, role {role}"
    if not exists:
        raise AirflowFailException(
            f'{details}: public."BlogPost" tidak ditemukan. Periksa koneksi Airflow '
            "dan migrasi 20261225150000_user_blog pada database sumber."
        )
    if not readable:
        raise AirflowFailException(f'{details}: tidak ada izin SELECT pada public."BlogPost".')
    return hook
