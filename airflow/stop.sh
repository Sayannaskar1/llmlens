#!/usr/bin/env bash
# Stop the Airflow processes started by airflow/start.sh (only those, by their saved process ids).
set -uo pipefail
RUN="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../airflow_home/processes"
for name in api-server scheduler dag-processor; do
  f="$RUN/$name.pid"
  [ -f "$f" ] || continue
  pid="$(cat "$f")"
  if kill -0 "$pid" 2>/dev/null; then
    pkill -TERM -P "$pid" 2>/dev/null; kill -TERM "$pid"
    for _ in $(seq 1 30); do kill -0 "$pid" 2>/dev/null || break; sleep 1; done
    echo "stopped $name (pid $pid)"
  fi
  rm -f "$f"
done
