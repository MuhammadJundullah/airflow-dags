#!/opt/airflow/dbt-venv/bin/python
"""Bridge the Git DAG's restricted subprocess and Parquet contract to remote dbt."""
import base64
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
PROJECT = Path(os.getenv("MYPORTO_DBT_PROJECT_DIR") or ROOT / "dbt" / "myporto")
DBT = Path(sys.executable).with_name("dbt")
CONFIG = Path("/dev/shm/myporto-spark.json")
SECRET = "DBT_ENV_SECRET_SPARK_TOKEN"
KEYS = [SECRET, *("DBT_SPARK_" + key for key in (
    "TARGET", "HOST", "PORT", "USER", "AUTH", "CATALOG", "BRONZE_SCHEMA", "SILVER_SCHEMA"
))]


def snapshot_config():
    # The Git DAG only forwards PATH, HOME, TZ and dbt telemetry flags.
    os.umask(0o077)
    if os.getenv("DBT_SPARK_TOKEN"):
        os.environ.setdefault(SECRET, os.environ["DBT_SPARK_TOKEN"])
    path = CONFIG.with_suffix("." + uuid4().hex)
    with path.open("x") as f:
        json.dump({k: os.environ[k] for k in KEYS if k in os.environ}, f)
    path.replace(CONFIG)


def configure():
    if CONFIG.exists():
        for key, value in json.loads(CONFIG.read_text()).items():
            if key in KEYS:
                os.environ.setdefault(key, value)
    if not re.fullmatch(r"[a-zA-Z0-9.-]+", os.getenv("DBT_SPARK_HOST", "")):
        raise SystemExit("DBT_SPARK_HOST must be a hostname without protocol or port")
    target = os.getenv("DBT_SPARK_TARGET", "space")
    if target == "space":
        if not os.getenv(SECRET):
            raise SystemExit("Missing Spark SQL token")
    elif target != "thrift" or os.getenv("DBT_SPARK_AUTH", "NONE") not in ("NONE", "NOSASL"):
        raise SystemExit("Expected space or private thrift with NONE/NOSASL")
    os.environ["DBT_SEND_ANONYMOUS_USAGE_STATS"] = "false"
    os.environ["DBT_VERSION_CHECK"] = "false"


def connect():
    from pyhive import hive

    catalog = os.getenv("DBT_SPARK_CATALOG", "lake")
    if not re.fullmatch("[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise SystemExit("Invalid DBT_SPARK_CATALOG")
    params = {"spark.sql.defaultCatalog": catalog, "spark.sql.session.timeZone": "UTC"}
    host = os.environ["DBT_SPARK_HOST"]
    if os.getenv("DBT_SPARK_TARGET", "space") == "space":
        from thrift.transport.THttpClient import THttpClient

        port = int(os.getenv("DBT_SPARK_PORT", "443"))
        transport = THttpClient(f"https://{host}:{port}/sql/protocolv1/o/0/spark")
        auth = base64.b64encode(("token:" + os.environ[SECRET]).encode()).decode()
        transport.setCustomHeaders({"Authorization": "Basic " + auth})
        transport.setTimeout(300000)
        return hive.connect(thrift_transport=transport, configuration=params)
    return hive.connect(host=host, port=int(os.getenv("DBT_SPARK_PORT", "10000")),
                        username=os.getenv("DBT_SPARK_USER", "dbt"),
                        auth=os.getenv("DBT_SPARK_AUTH", "NONE"), configuration=params)


def export(cursor, relation, path):
    from datetime import date
    import pyarrow as pa
    import pyarrow.parquet as pq

    types = dict(STRING_TYPE=pa.string(), BOOLEAN_TYPE=pa.bool_(), INT_TYPE=pa.int32(),
                 BIGINT_TYPE=pa.int64(), DOUBLE_TYPE=pa.float64(), DATE_TYPE=pa.date32())
    cursor.execute(f"select * from {relation}")
    schema = pa.schema([(col[0].split(".")[-1], types[col[1]]) for col in cursor.description])
    cursor.arraysize = 4096
    with pq.ParquetWriter(path, schema) as out:
        while rows := cursor.fetchmany(4096):
            arrays = []
            for field, values in zip(schema, zip(*rows)):
                if pa.types.is_date(field.type):
                    values = [date.fromisoformat(v) if isinstance(v, str) else v for v in values]
                arrays.append(pa.array(values, type=field.type))
            out.write_table(pa.Table.from_arrays(arrays, schema=schema))


def build(layer):
    # Unique namespaces prevent failed tests and concurrent builds from changing final tables.
    schema = "myporto_stage_" + uuid4().hex
    os.environ["DBT_SPARK_SCHEMA"] = schema
    tables = sorted(p.stem for p in Path("models", layer).glob("*.sql"))
    if not tables or not all(re.fullmatch("[a-z_]+", t) for t in tables):
        raise SystemExit("Invalid model names or missing project")
    with connect() as conn, conn.cursor() as cursor:
        cursor.execute("select current_catalog(), current_timezone()")
        if tuple(cursor.fetchone()) != (os.getenv("DBT_SPARK_CATALOG", "lake"), "UTC"):
            raise SystemExit("Spark must use the configured Iceberg catalog and UTC")
        cursor.execute(f"create namespace {schema}")
        try:
            subprocess.run([DBT, "build", "--select", f"tag:{layer}", "--profiles-dir", "."],
                           check=True)
            for table in tables:
                export(cursor, f"{schema}.{table}", Path("output", table + ".parquet"))
        finally:
            # Only the random namespace created above is eligible for cleanup.
            for table in tables:
                cursor.execute(f"drop table if exists {schema}.{table} purge")
            cursor.execute(f"drop namespace {schema} restrict")


def main(args):
    if args == ["--snapshot-config"]:
        snapshot_config()
        return
    configure()
    if args == ["debug"]:
        subprocess.run([DBT, "debug", "--profiles-dir", "."], cwd=PROJECT, check=True)
        return
    for layer in ("silver", "gold"):
        if args == ["build", "--select", f"tag:{layer}", "--profiles-dir", "."]:
            build(layer)
            return
    raise SystemExit("Expected debug or build --select tag:{silver,gold} --profiles-dir .")


if __name__ == "__main__":
    main(sys.argv[1:])
