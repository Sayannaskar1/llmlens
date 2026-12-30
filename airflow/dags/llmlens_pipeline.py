"""Phase 7: the LLMLens pipeline as one Airflow DAG.

    ingest -> check -> transform -> detect -> score

Every task runs the same command used by hand (`python -m llmlens ...`) with the project's own .venv,
not Airflow's environment. No pipeline logic lives in this file (docs/ARCHITECTURE.md).

Parameters (set them when triggering a run):
  data_dir    folder to work on, relative to the project (default: $LLMLENS_AIRFLOW_DATA_DIR or data/dev)
  start_date  with end_date: a backfill. Ingest rebuilds those dt= folders from raw in one
  end_date    transaction instead of loading new files. Transform and detect always rebuild
              everything, so the hours after the range see their full 72-hour baseline.
"""

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

PROJECT = Path(__file__).resolve().parents[2]
PYTHON = PROJECT / ".venv" / "bin" / "python"

# Values reach the shell as environment variables, never pasted into the command text.
ENV = {
    "LLMLENS_PYTHON": str(PYTHON),
    "DATA_DIR": "{{ params.data_dir }}",
    "START_DATE": "{{ params.start_date or '' }}",
    "END_DATE": "{{ params.end_date or '' }}",
}

INGEST = """
set -euo pipefail
if [ -n "$START_DATE" ] || [ -n "$END_DATE" ]; then
  "$LLMLENS_PYTHON" -m llmlens ingest --engine duckdb --data-dir "$DATA_DIR" --start-date "$START_DATE" --end-date "$END_DATE"
else
  "$LLMLENS_PYTHON" -m llmlens ingest --engine duckdb --data-dir "$DATA_DIR"
fi
"""

COMMANDS = {
    "ingest": INGEST,
    "check": '"$LLMLENS_PYTHON" -m llmlens check --engine duckdb --data-dir "$DATA_DIR"',
    "transform": '"$LLMLENS_PYTHON" -m llmlens transform --engine duckdb --data-dir "$DATA_DIR"',
    "detect": '"$LLMLENS_PYTHON" -m llmlens detect --data-dir "$DATA_DIR"',
    "score": '"$LLMLENS_PYTHON" -m llmlens score --data-dir "$DATA_DIR"',
}

with DAG(
    dag_id="llmlens_pipeline",
    description="Synthetic LLM traces: ingest, check, dbt transform, detect, score (DuckDB engine)",
    schedule="@daily",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,  # missed days are not replayed: new raw files are found by the manifest, not by date
    max_active_runs=1,  # one run at a time: DuckDB allows one writer
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
    params={
        "data_dir": Param(os.environ.get("LLMLENS_AIRFLOW_DATA_DIR", "data/dev"), type="string", minLength=1),
        "start_date": Param(None, type=["null", "string"], format="date"),
        "end_date": Param(None, type=["null", "string"], format="date"),
    },
    tags=["llmlens"],
) as dag:
    previous = None
    for name, command in COMMANDS.items():
        task = BashOperator(task_id=name, bash_command=command, env=ENV, append_env=True, cwd=str(PROJECT))
        if previous is not None:
            previous >> task
        previous = task
