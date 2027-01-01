"""Orchestrate dbt and submit Iceberg SQL. All table data stays on Spark."""
import json
import os
from pathlib import Path
import sys

from myporto_layers import LAYERS
from spark_runner import DBT, configure, connect


def check_config(layer):
    # The ingestion and BigQuery DAGs use these exact namespaces.
    for key, default in (("CATALOG", "lake"), ("BRONZE_SCHEMA", "bronze"),
                         ("SILVER_SCHEMA", "silver"), ("GOLD_SCHEMA", "gold"),
                         ("SCHEMA", f"myporto_stage_{layer}")):
        if os.getenv(f"DBT_SPARK_{key}", default) != default:
            raise ValueError(f"Expected DBT_SPARK_{key}={default}")


def publish(layer):
    names = LAYERS[layer][1]
    # Only publish when this particular dbt invocation built the complete layer.
    path = Path(os.environ["DBT_TARGET_PATH"]) / "run_results.json"
    results = json.loads(path.read_text())["results"]
    built = {r["unique_id"] for r in results if r["status"] == "success"}
    expected = {f"model.myporto.{name}" for name in names}
    if not expected <= built or any(r["status"] not in ("pass", "success") for r in results):
        raise RuntimeError(f"Incomplete dbt build for {layer}: missing {sorted(expected - built)}")
    if not any(r["status"] == "pass" for r in results):
        raise RuntimeError(f"No data tests passed for {layer}")

    stage = os.environ["DBT_SPARK_SCHEMA"]
    with connect() as conn, conn.cursor() as cursor:
        cursor.execute("select current_catalog(), current_timezone()")
        if tuple(cursor.fetchone()) != ("lake", "UTC"):
            raise RuntimeError("Unexpected Spark catalog or session timezone")
        # Check the whole staging layer before replacing any production table.
        for name in names:
            cursor.execute(f"select count(*) from lake.{stage}.{name}.snapshots")
            if cursor.fetchone()[0] < 1:
                raise RuntimeError(f"Missing Iceberg snapshot for {stage}.{name}")
        cursor.execute(f"create namespace if not exists lake.{layer}")
        for name in names:
            source = f"lake.{stage}.{name}"
            target = f"lake.{layer}.{name}"
            print(f"Publishing {source} -> {target}", flush=True)
            cursor.execute(f"create or replace table {target} using iceberg as select * from {source}")
            cursor.execute(f"""
                select (select count(*) from {source}),
                       (select count(*) from {target}),
                       (select max(committed_at) from {target}.snapshots)
            """)
            staged, written, snapshot = cursor.fetchone()
            if staged != written or snapshot is None:
                raise RuntimeError(f"Iceberg verification failed for {target}")
            print(f"Verified {target} rows={written} snapshot={snapshot}", flush=True)


if __name__ == "__main__":
    configure()
    check_config(os.environ["DBT_LAYER"])
    if sys.argv[1] == "build":
        os.execv(DBT, [str(DBT), *sys.argv[1:]])
    elif sys.argv[1] == "publish":
        publish(os.environ["DBT_LAYER"])
    else:
        raise SystemExit("Expected build or publish")
