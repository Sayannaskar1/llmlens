"""Phase 7: the Airflow DAG. Runs only in .venv-airflow (skipped in .venv, which has no Airflow):

    .venv-airflow/bin/python -m pytest tests/test_dag.py

AIRFLOW_HOME is a temporary folder, so these tests never touch airflow_home/ or ~/airflow.
"""

import atexit
import os
import shutil
import subprocess
import sys
import tempfile
from datetime import date
from pathlib import Path

PROJECT = Path(__file__).resolve().parent.parent
_HOME = tempfile.mkdtemp(prefix="llmlens-airflow-test-")
atexit.register(shutil.rmtree, _HOME, ignore_errors=True)
os.environ["AIRFLOW_HOME"] = _HOME  # must be set before Airflow is imported
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
os.environ["AIRFLOW__CORE__DAGS_FOLDER"] = str(PROJECT / "airflow" / "dags")
os.environ.pop("LLMLENS_AIRFLOW_DATA_DIR", None)

import pytest  # noqa: E402

# "airflow.sdk", not "airflow": the project folder airflow/ would import as an empty namespace package
pytest.importorskip("airflow.sdk", reason="Airflow is installed only in .venv-airflow (phase 7)")

from airflow.dag_processing.dagbag import DagBag  # noqa: E402

DAG_FOLDER = PROJECT / "airflow" / "dags"
TASKS = ["ingest", "check", "transform", "detect", "score"]


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAG_FOLDER))  # example DAGs are off through AIRFLOW__CORE__LOAD_EXAMPLES


@pytest.fixture(scope="module")
def dag(dagbag):
    return dagbag.dags["llmlens_pipeline"]  # the parsed DAG (get_dag() would read Airflow's database)


def test_dag_loads_without_errors(dagbag):
    assert dagbag.import_errors == {}
    assert sorted(dagbag.dag_ids) == ["llmlens_pipeline"]  # one DAG, no example DAGs


def test_tasks_run_in_order(dag):
    assert sorted(dag.task_ids) == sorted(TASKS)
    for before, after in zip(TASKS, TASKS[1:]):
        assert dag.get_task(before).downstream_task_ids == {after}
    assert dag.get_task("ingest").upstream_task_ids == set()


def test_retries_one_run_at_a_time_and_schedule(dag):
    assert all(dag.get_task(t).retries == 2 for t in TASKS)
    assert dag.max_active_runs == 1
    assert dag.catchup is False
    assert dag.schedule == "@daily"


def test_every_task_calls_the_existing_command_with_the_project_venv(dag):
    for t in TASKS:
        task = dag.get_task(t)
        assert f'"$LLMLENS_PYTHON" -m llmlens {t} ' in task.bash_command
        assert task.env["LLMLENS_PYTHON"] == str(PROJECT / ".venv" / "bin" / "python")
        assert task.cwd == str(PROJECT)
        assert "{{" not in task.bash_command  # values arrive as environment variables, not in the command text
    for t in ("ingest", "check", "transform"):
        assert "--engine duckdb" in dag.get_task(t).bash_command


def test_parameters(dag):
    params = dag.params.dump()
    assert params == {"data_dir": "data/dev", "start_date": None, "end_date": None}


@pytest.mark.parametrize("start, end, expected", [
    ("", "", "ingest --engine duckdb --data-dir data/x"),
    ("2026-11-10", "2026-11-12", "ingest --engine duckdb --data-dir data/x --start-date 2026-11-10 --end-date 2026-11-12"),
    ("2026-11-10", "", "ingest --engine duckdb --data-dir data/x --start-date 2026-11-10 --end-date "),
])
def test_ingest_script_passes_a_backfill_range_only_when_given(dag, tmp_path, start, end, expected):
    fake = tmp_path / "python"
    fake.write_text('#!/bin/sh\nshift 2\necho "$@"\n')  # drops "-m llmlens", prints the rest
    fake.chmod(0o755)
    out = subprocess.run(["bash", "-c", dag.get_task("ingest").bash_command], capture_output=True, text=True, check=True,
                         env={**os.environ, "LLMLENS_PYTHON": str(fake), "DATA_DIR": "data/x",
                              "START_DATE": start, "END_DATE": end})
    assert out.stdout.strip() == expected.strip()  # one date only: `ingest` itself then rejects the run


def test_airflow_settings_are_local_only(tmp_path):
    env = {**os.environ, "LLMLENS_AIRFLOW_HOME": str(tmp_path)}

    def value(section: str, key: str) -> str:
        out = subprocess.run([str(PROJECT / "airflow" / "airflow.sh"), "config", "get-value", section, key],
                             capture_output=True, text=True, env=env, check=True)
        return out.stdout.strip()

    assert value("api", "host") == "127.0.0.1"
    assert value("core", "load_examples") == "False"
    assert value("api", "expose_config") == "False"
    assert value("core", "execution_api_server_url").startswith("http://127.0.0.1:")
    assert "--skip-serve-logs" in (PROJECT / "airflow" / "start.sh").read_text()


def test_full_dag_run_on_generated_data(dag, tmp_path):
    """A real in-process Airflow run of all five tasks on 5,000 generated rows."""
    subprocess.run([sys.executable, "-m", "airflow", "db", "migrate"], check=True, capture_output=True)
    data_dir = tmp_path / "data"
    py = str(PROJECT / ".venv" / "bin" / "python")
    subprocess.run([py, "-m", "llmlens", "generate", "--rows", "5000", "--data-dir", str(data_dir),
                    "--end-date", date(2026, 11, 30).isoformat()], check=True, cwd=PROJECT, capture_output=True)
    run = dag.test(run_conf={"data_dir": str(data_dir)})
    assert run.state == "success"
    states = {ti.task_id: ti.state for ti in run.get_task_instances()}
    assert states == {t: "success" for t in TASKS}
    assert (data_dir / "score.json").exists()
