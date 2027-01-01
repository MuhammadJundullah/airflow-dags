#!/usr/bin/env bash
set -euo pipefail
umask 077
layer=${1:?missing layer}
case "$layer" in silver|gold) ;; *) exit 2 ;; esac
base=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$base")
project=${MYPORTO_DBT_PROJECT_DIR:-$root/dbt/myporto}
venv=${MYPORTO_DBT_VENV:-/opt/airflow/dbt-venv}
export PATH="$venv/bin:$PATH"
export PYTHONPATH="$base:$root/dags"
export DBT_LAYER="$layer"
export DBT_SPARK_SCHEMA="myporto_stage_$layer"
export DBT_SEND_ANONYMOUS_USAGE_STATS=false DBT_VERSION_CHECK=false
work=$(mktemp -d)
trap 'rc=$?; if (( rc )); then echo "dbt-spark $layer failed (exit $rc)" >&2; fi; rm -rf -- "$work"' EXIT
export DBT_LOG_PATH="$work/logs" DBT_TARGET_PATH="$work/target"
cd "$project"
# Load the service's protected Spark config without putting secrets on the command line.
echo "Starting dbt-spark build for $layer"
dbt() { "$venv/bin/python" "$base/remote.py" "$@"; }
dbt build --select "tag:$layer" --profiles-dir . --fail-fast
"$venv/bin/python" "$base/remote.py" publish
echo "Verified Iceberg layer $layer"
