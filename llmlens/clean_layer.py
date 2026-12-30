"""Phase 6: where the clean layer lives, for either engine, as seen from DuckDB.

- engine "duckdb" (default): tables in <data-dir>/llmlens.duckdb
- engine "spark": Iceberg tables in <data-dir>/warehouse/llmlens/<table>, written by PySpark

`connect_clean()` returns a DuckDB connection in which the names clean_traces, quarantine,
ingest_manifest and model_prices work for both engines, so `check`, the dashboard and dbt use one set
of SQL. For Spark they are temporary views over `iceberg_scan`, pinned to one snapshot.

DuckDB's Iceberg extension is downloaded once into the project's .duckdb_extensions/ folder. Automatic
installs are off, so nothing is written to ~/.duckdb.
"""

import logging
from pathlib import Path

import duckdb

from llmlens import config

log = logging.getLogger(__name__)

ENGINES = ("duckdb", "spark")
WAREHOUSE_DIR_NAME = "warehouse"
NAMESPACE = "llmlens"
CLEAN_TABLES = ("clean_traces", "quarantine", "ingest_manifest", "model_prices")
EXTENSION_DIR = config.PROJECT_ROOT / ".duckdb_extensions"
_RAW = ("trace_id VARCHAR, ts TIMESTAMPTZ, source VARCHAR, feature VARCHAR, model VARCHAR, prompt_tokens BIGINT, "
        "completion_tokens BIGINT, latency_ms DOUBLE, status VARCHAR, error_type VARCHAR, quality_score DOUBLE")
# Columns of each table, used for a table that exists but has no snapshot yet (nothing written).
COLUMNS = {
    "clean_traces": _RAW + ", cost_usd DOUBLE, source_file VARCHAR, ingested_at TIMESTAMPTZ",
    "quarantine": _RAW + ", reason VARCHAR, source_file VARCHAR, row_number BIGINT, ingested_at TIMESTAMPTZ",
    "ingest_manifest": "source_file VARCHAR, file_hash VARCHAR, rows_raw BIGINT, rows_clean BIGINT, "
                       "rows_quarantined BIGINT, rows_duplicate BIGINT, ingested_at TIMESTAMPTZ",
    "model_prices": "model VARCHAR, input_price DOUBLE, output_price DOUBLE",
}
DB_FILE_NAME = "llmlens.duckdb"


class CleanLayerError(Exception):
    """The clean layer for the chosen engine is missing or cannot be read."""


def warehouse_dir(data_dir: Path) -> Path:
    return data_dir / WAREHOUSE_DIR_NAME


def table_dir(data_dir: Path, table: str) -> Path:
    return warehouse_dir(data_dir) / NAMESPACE / table


def iceberg_exists(data_dir: Path) -> bool:
    return (table_dir(data_dir, "ingest_manifest") / "metadata" / "version-hint.text").is_file()


def extension_config() -> dict:
    return {"extension_directory": str(EXTENSION_DIR), "autoinstall_known_extensions": False,
            "autoload_known_extensions": False}


def duckdb_connect(database: str = ":memory:", read_only: bool = False) -> duckdb.DuckDBPyConnection:
    """A DuckDB connection that installs and loads extensions only from the project folder."""
    con = duckdb.connect(database, read_only=read_only, config=extension_config())
    con.execute("SET TimeZone = 'UTC'")
    return con


def load_iceberg(con: duckdb.DuckDBPyConnection) -> None:
    try:
        con.execute("LOAD iceberg")
    except duckdb.Error:
        log.info("Downloading DuckDB's iceberg extension once into %s", EXTENSION_DIR)
        EXTENSION_DIR.mkdir(exist_ok=True)
        con.execute("INSTALL avro")  # iceberg needs it; with autoinstall off it must be named
        con.execute("INSTALL iceberg")
        con.execute("LOAD iceberg")


def snapshot_ids(con: duckdb.DuckDBPyConnection, data_dir: Path) -> dict[str, int | None]:
    """The current (newest) snapshot of every clean table; None for a table nothing was written to yet."""
    ids = {}
    for table in CLEAN_TABLES:
        path = table_dir(data_dir, table)
        if not (path / "metadata" / "version-hint.text").is_file():
            raise CleanLayerError(f"No Iceberg table at {path}. Run `python -m llmlens ingest --engine spark`.")
        row = con.execute("SELECT snapshot_id FROM iceberg_snapshots(?) ORDER BY sequence_number DESC LIMIT 1",
                          [str(path)]).fetchone()
        ids[table] = None if row is None else int(row[0])
    return ids


def create_iceberg_views(con: duckdb.DuckDBPyConnection, data_dir: Path,
                         snapshots: dict[str, int | None] | None = None) -> dict[str, int | None]:
    """Temporary views named like the DuckDB tables, each reading ONE fixed Iceberg snapshot."""
    load_iceberg(con)
    snapshots = snapshots or snapshot_ids(con, data_dir)
    for table in CLEAN_TABLES:
        path = str(table_dir(data_dir, table)).replace("'", "''")
        if snapshots[table] is None:
            columns = ", ".join(f"CAST(NULL AS {c.split(' ', 1)[1]}) AS {c.split(' ', 1)[0]}"
                                for c in COLUMNS[table].split(", "))
            con.execute(f"CREATE OR REPLACE TEMP VIEW {table} AS SELECT {columns} WHERE false")
        else:
            con.execute(f"CREATE OR REPLACE TEMP VIEW {table} AS "
                        f"SELECT * FROM iceberg_scan('{path}', snapshot_from_id = {int(snapshots[table])})")
    return snapshots


def engine_of(data_dir: Path) -> str:
    """For readers without an --engine option (the dashboard): the engine that loaded this folder."""
    db = data_dir / DB_FILE_NAME
    if db.is_file():
        con = duckdb_connect(str(db), read_only=True)
        try:
            has_manifest = con.execute("SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'main' "
                                       "AND table_name = 'ingest_manifest'").fetchone()[0]
        finally:
            con.close()
        if has_manifest:
            return "duckdb"
    return "spark" if iceberg_exists(data_dir) else "duckdb"


def connect_clean(data_dir: Path, engine: str, read_only: bool = True) -> duckdb.DuckDBPyConnection:
    """A connection where clean_traces, quarantine, ingest_manifest and model_prices can be queried."""
    if engine not in ENGINES:
        raise ValueError(f"engine must be one of {ENGINES}")
    db = data_dir / DB_FILE_NAME
    if engine == "duckdb":
        if not db.is_file():
            raise CleanLayerError(f"No database in {data_dir}. Run `python -m llmlens ingest` first.")
        return duckdb_connect(str(db), read_only=read_only)
    if not iceberg_exists(data_dir):
        raise CleanLayerError(f"No Iceberg clean layer in {warehouse_dir(data_dir)}. "
                              "Run `python -m llmlens ingest --engine spark` first.")
    con = duckdb_connect(str(db), read_only=read_only) if db.is_file() else duckdb_connect()
    try:
        create_iceberg_views(con, data_dir)
    except BaseException:
        con.close()
        raise
    return con
