"""Phase 5: build and test the dbt models for one data folder, then publish them.

1. `dbt build` (a separate process) builds every model into the `staging` schema of
   <data-dir>/llmlens.duckdb and runs every dbt test there. The live tables in `main` are not touched.
2. Only if dbt exits cleanly, one DuckDB transaction copies each table from `staging` into `main`
   and drops `anomalies` and `judged_hours`, which were computed from the old metrics.
   Readers therefore see all old tables or all new ones, never a mix: if a test fails, nothing
   live changes; if the process dies before COMMIT, DuckDB undoes the whole transaction.

DuckDB cannot move a table to another schema (no ALTER TABLE ... SET SCHEMA), so publishing copies
the tables. Copying 1 million rows takes about a second.
"""

import json
import logging
import os
import shutil
import subprocess
import sys
from pathlib import Path

from llmlens import clean_layer, config
from llmlens.ingest import connect, db_path

log = logging.getLogger(__name__)

DBT_DIR = config.PROJECT_ROOT / "dbt"
STAGING_SCHEMA = "staging"  # must match `schema:` in dbt/profiles.yml
# The tables that readers use. stg_traces is an internal view and stays in staging.
LIVE_TABLES = ("fct_llm_calls", "dim_model", "dim_feature", "hourly_metrics", "daily_cost")
# Computed from the old metrics: removed so nobody mixes new metrics with old flags. Run detect again.
STALE_AFTER_PUBLISH = ("anomalies", "judged_hours")


class TransformError(Exception):
    """dbt could not run, or a dbt model or test failed."""


def dbt_executable() -> str:
    """The dbt installed next to this Python (the project's .venv), else whatever is on PATH."""
    beside_python = Path(sys.executable).parent / "dbt"
    if beside_python.exists():
        return str(beside_python)
    found = shutil.which("dbt")
    if not found:
        raise TransformError("dbt is not installed. Run `pip install -r requirements.txt` with .venv active.")
    return found


def run_dbt(data_dir: Path, quiet: bool, dbt_vars: dict | None = None) -> None:
    env = {**os.environ,
           "LLMLENS_DUCKDB_PATH": str(db_path(data_dir).resolve()),
           "LLMLENS_DUCKDB_EXTENSION_DIR": str(clean_layer.EXTENSION_DIR),
           "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
    cmd = [dbt_executable(), "build", "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR)]
    if dbt_vars:
        cmd += ["--vars", json.dumps(dbt_vars)]
    if quiet:
        cmd += ["--log-level", "warn"]
    log.info("dbt build into schema %s of %s", STAGING_SCHEMA, db_path(data_dir))
    result = subprocess.run(cmd, env=env, cwd=DBT_DIR)
    if result.returncode != 0:
        raise TransformError(f"dbt build failed for {data_dir} (exit code {result.returncode}). "
                             "Fix the failing model or test above. The live tables were NOT changed "
                             "and detect was NOT run.")


def publish_step(table: str) -> None:
    """Called after each table is copied, inside the transaction. Does nothing; tests replace it to
    simulate a crash halfway through publishing."""


def publish(data_dir: Path) -> None:
    con = connect(data_dir)
    try:
        con.execute("BEGIN TRANSACTION")
        try:
            for table in LIVE_TABLES:
                con.execute(f"CREATE OR REPLACE TABLE main.{table} AS SELECT * FROM {STAGING_SCHEMA}.{table}")
                publish_step(table)
            for table in STALE_AFTER_PUBLISH:
                con.execute(f"DROP TABLE IF EXISTS main.{table}")
            con.execute("DROP VIEW IF EXISTS main.stg_traces")  # left by phase 5 runs before the swap
            con.execute("COMMIT")
        except BaseException:
            con.execute("ROLLBACK")
            raise
        # The staging copies are no longer needed; dbt rebuilds them on the next run.
        con.execute(f"DROP SCHEMA IF EXISTS {STAGING_SCHEMA} CASCADE")
    finally:
        con.close()
    log.info("Published %s in one transaction; removed %s (run `python -m llmlens detect` next)",
             ", ".join(LIVE_TABLES), " and ".join(STALE_AFTER_PUBLISH))


def spark_vars(data_dir: Path, snapshots: dict[str, int] | None) -> dict:
    """dbt variables for the Spark engine: where the Iceberg tables are and which snapshot to read."""
    if not clean_layer.iceberg_exists(data_dir):
        raise TransformError(f"No Iceberg clean layer in {clean_layer.warehouse_dir(data_dir)}. "
                             "Run `python -m llmlens ingest --engine spark` first.")
    con = clean_layer.duckdb_connect()
    try:
        clean_layer.load_iceberg(con)  # downloads the extension once, before dbt needs it
        snapshots = snapshots or clean_layer.snapshot_ids(con, data_dir)
    finally:
        con.close()
    if snapshots.get("clean_traces") is None or snapshots.get("model_prices") is None:
        raise TransformError(f"The Iceberg clean layer in {data_dir} has no data yet. Run "
                             "`python -m llmlens ingest --engine spark` on a folder with raw files.")
    snapshots = {t: snapshots[t] for t in ("clean_traces", "model_prices")}  # the tables dbt reads
    warehouse = (clean_layer.warehouse_dir(data_dir) / clean_layer.NAMESPACE).resolve()
    log.info("dbt reads Iceberg snapshots %s", snapshots)
    return {"engine": "spark", "warehouse": str(warehouse), "snapshots": snapshots}


def transform(data_dir: Path, quiet: bool = False, engine: str = "duckdb",
              snapshots: dict[str, int] | None = None) -> None:
    """engine "duckdb": read the clean tables in llmlens.duckdb. engine "spark": read the Iceberg tables,
    each at one fixed snapshot (the newest when transform starts, or the ones given), and write the
    dbt tables into llmlens.duckdb, which is created if needed."""
    if engine == "spark":
        dbt_vars = spark_vars(data_dir, snapshots)
    elif engine == "duckdb":
        if not db_path(data_dir).exists():
            raise TransformError(f"No database in {data_dir}. Run `python -m llmlens ingest` first.")
        dbt_vars = None
    else:
        raise ValueError("engine must be duckdb or spark")
    run_dbt(data_dir, quiet, dbt_vars)
    publish(data_dir)
