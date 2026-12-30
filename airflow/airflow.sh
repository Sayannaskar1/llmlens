#!/usr/bin/env bash
# Run the Airflow CLI for this project only (phase 7). Every setting is here or in airflow_home/,
# which Git ignores: the database, logs, generated secrets and the generated admin password live there.
#   airflow/airflow.sh dags list
set -euo pipefail
PROJECT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export AIRFLOW_HOME="${LLMLENS_AIRFLOW_HOME:-$PROJECT/airflow_home}"   # tests use a temporary folder
export AIRFLOW__CORE__DAGS_FOLDER="$PROJECT/airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False          # no example DAGs
export AIRFLOW__CORE__EXECUTOR=LocalExecutor
export AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=True
export AIRFLOW__API__HOST=127.0.0.1                # web UI and API: this computer only
export AIRFLOW__API__PORT="${LLMLENS_AIRFLOW_PORT:-8080}"
export AIRFLOW__API__EXPOSE_CONFIG=False
export AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://127.0.0.1:${AIRFLOW__API__PORT}/execution/"
export AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK=False
export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS=admin:admin   # user name and role only; the password is generated into airflow_home/
# Airflow 3.4.1 has no usage-data collection to turn off (checked in its code). StatsD and
# OpenTelemetry are off by default and stay off.
exec "$PROJECT/.venv-airflow/bin/airflow" "$@"
