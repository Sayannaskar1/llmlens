#!/usr/bin/env bash
# Start Airflow in the background (phase 7): database setup, DAG processor, scheduler, web UI.
# Stop it with airflow/stop.sh. Process logs: airflow_home/processes/.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUN="$HERE/../airflow_home/processes"
mkdir -p "$RUN"
"$HERE/airflow.sh" db migrate > "$RUN/db-migrate.log" 2>&1
start() {
  local name="$1"; shift
  if [ -f "$RUN/$name.pid" ] && kill -0 "$(cat "$RUN/$name.pid")" 2>/dev/null; then echo "$name already running"; return; fi
  nohup "$HERE/airflow.sh" "$@" > "$RUN/$name.log" 2>&1 &
  echo $! > "$RUN/$name.pid"
  echo "started $name (pid $!)"
}
start dag-processor dag-processor
# --skip-serve-logs: Airflow's worker log server always listens on every network address and has no
# setting to change that. With the LocalExecutor the web UI reads task logs from local files instead.
start scheduler scheduler --skip-serve-logs
start api-server api-server --host 127.0.0.1 --port "${LLMLENS_AIRFLOW_PORT:-8080}"
echo "Web UI: http://127.0.0.1:${LLMLENS_AIRFLOW_PORT:-8080} (user admin; password in airflow_home/simple_auth_manager_passwords.json.generated)"
