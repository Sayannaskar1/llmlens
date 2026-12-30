"""Every query the dashboard uses. No Streamlit here, so tests can compare these numbers with SQL.

The database is opened read-only and closed after each query, so the dashboard never blocks
the pipeline (DuckDB allows one writer at a time).
"""

import os
import re
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd

from llmlens import clean_layer, config
from llmlens.ingest import DB_FILE_NAME

DEFAULT_DATA_ROOT = Path("data")
EVALUATION_FILE = config.PROJECT_ROOT / "docs" / "EVALUATION.md"

# For each chart: the hourly_metrics column, its baseline in judged_hours, and its anomaly type.
CHARTS = {
    "Average cost per ok call (USD)": ("avg_cost_usd", "baseline_cost", "cost_spike"),
    "p95 latency of ok calls (ms)": ("p95_latency_ms", "baseline_latency", "latency_spike"),
    "Error rate": ("error_rate", "baseline_error", "error_spike"),
    "Average quality score": ("avg_quality", "baseline_quality", "quality_drop"),
}


class DashboardDataError(Exception):
    """Something the page should explain in plain words instead of showing an error screen."""


def data_root() -> Path:
    return Path(os.environ.get("LLMLENS_DATA_ROOT", DEFAULT_DATA_ROOT))


def available_datasets(root: Path) -> list[Path]:
    """data/dev first, then data/eval/*, keeping only folders that have a database."""
    candidates = [root / "dev"] + sorted((root / "eval").glob("*")) + sorted(
        p for p in root.glob("*") if p.name not in ("dev", "eval"))
    return [p for p in candidates if (p / DB_FILE_NAME).is_file()]


def query(data_dir: Path, sql: str, params: dict | None = None) -> pd.DataFrame:
    db = data_dir / DB_FILE_NAME
    if not db.is_file():
        raise DashboardDataError(f"No database in {data_dir}. Run `python -m llmlens ingest` first.")
    try:
        con = clean_layer.duckdb_connect(str(db), read_only=True)  # sets TimeZone UTC
    except duckdb.IOException as exc:
        raise DashboardDataError("The database is busy, probably because a pipeline command is writing to "
                                 "it. Wait for it to finish, then reload the page.") from exc
    try:
        has_manifest = con.execute("SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'main' "
                                   "AND table_name = 'ingest_manifest'").fetchone()[0]
        if not has_manifest and clean_layer.iceberg_exists(data_dir):
            # Loaded by Spark: quarantine and the manifest are Iceberg tables, read through views.
            clean_layer.create_iceberg_views(con, data_dir)
        return con.execute(sql, params or {}).df()
    except duckdb.CatalogException as exc:
        tables = {r[0] for r in con.execute("SELECT table_name FROM duckdb_tables() "
                                            "WHERE schema_name = 'main'").fetchall()}
        if "hourly_metrics" in tables:
            # transform publishes new metrics and removes the old flags in the same transaction.
            raise DashboardDataError(f"The metrics in {data_dir} were rebuilt and the old flags removed. "
                                     "Run `python -m llmlens detect`, then reload the page.") from exc
        raise DashboardDataError(f"A table is missing in {data_dir}. Run `python -m llmlens transform` and "
                                 "`python -m llmlens detect` first.") from exc
    finally:
        con.close()


def engine_label(data_dir: Path) -> str:
    """Which engine wrote this folder's clean layer. Never fails: the page must not break over a label."""
    try:
        engine = clean_layer.engine_of(data_dir)
    except duckdb.Error:
        return "Clean layer: unknown (database busy)"
    return "Clean layer: Iceberg tables (Spark)" if engine == "spark" else "Clean layer: DuckDB tables"


def filter_params(start: date, end: date, models: list[str]) -> dict:
    """Dates are inclusive: from 00:00 on `start` to the end of `end`, in UTC."""
    return {"start": pd.Timestamp(start, tz="UTC"), "end": pd.Timestamp(end + timedelta(days=1), tz="UTC"),
            "models": list(models)}


def date_bounds(data_dir: Path) -> tuple[date, date]:
    df = query(data_dir, "SELECT min(hour) AS lo, max(hour) AS hi FROM hourly_metrics")
    if df.empty or pd.isna(df.lo[0]):
        raise DashboardDataError("hourly_metrics is empty. Run the pipeline on a dataset with data.")
    return df.lo[0].date(), df.hi[0].date()


def models(data_dir: Path) -> list[str]:
    return query(data_dir, "SELECT DISTINCT model FROM hourly_metrics ORDER BY model").model.tolist()


def headline(data_dir: Path, start: date, end: date, chosen: list[str]) -> dict:
    """Totals over the filtered calls. p95 is calculated from the calls themselves, never by averaging
    hourly p95 values (which would be wrong)."""
    if not chosen:
        return {"calls": 0, "total_cost_usd": None, "error_rate": None, "p95_latency_ms": None}
    df = query(data_dir, """
        SELECT count(*)                                                        AS calls,
               sum(cost_usd)                                                   AS total_cost_usd,
               count(*) FILTER (WHERE status = 'error')::DOUBLE / nullif(count(*), 0) AS error_rate,
               quantile_cont(latency_ms, 0.95) FILTER (WHERE status = 'ok')    AS p95_latency_ms
        FROM fct_llm_calls
        WHERE called_at >= $start AND called_at < $end AND list_contains($models, model)
    """, filter_params(start, end, chosen))
    row = df.iloc[0]
    clean = lambda v: None if pd.isna(v) else float(v)
    return {"calls": int(row.calls), "total_cost_usd": clean(row.total_cost_usd),
            "error_rate": clean(row.error_rate), "p95_latency_ms": clean(row.p95_latency_ms)}


def hourly(data_dir: Path, start: date, end: date, chosen: list[str]) -> pd.DataFrame:
    """hourly_metrics with each metric's baseline and a flagged column per anomaly type."""
    if not chosen:
        return pd.DataFrame()
    flag_cols = ",\n".join(
        f"bool_or(a.anomaly_type = '{kind}') IS TRUE AS flag_{kind}" for _, _, kind in CHARTS.values())
    baselines = ", ".join(f"j.{b}" for _, b, _ in CHARTS.values())
    return query(data_dir, f"""
        SELECT m.*, {baselines}, j.hour IS NOT NULL AS judged,
               {flag_cols}
        FROM hourly_metrics m
        LEFT JOIN judged_hours j USING (hour, model)
        LEFT JOIN anomalies a USING (hour, model)
        WHERE m.hour >= $start AND m.hour < $end AND list_contains($models, m.model)
        GROUP BY ALL
        ORDER BY m.hour, m.model
    """, filter_params(start, end, chosen))


def anomalies(data_dir: Path, start: date, end: date, chosen: list[str]) -> pd.DataFrame:
    if not chosen:
        return pd.DataFrame()
    return query(data_dir, """
        SELECT hour, model, anomaly_type, metric, value, baseline
        FROM anomalies
        WHERE hour >= $start AND hour < $end AND list_contains($models, model)
        ORDER BY hour, model, metric
    """, filter_params(start, end, chosen))


def data_quality(data_dir: Path) -> dict:
    """Whole dataset, not filtered: many quarantined rows have no valid timestamp to filter on."""
    totals = query(data_dir, """
        SELECT count(*) AS files, sum(rows_raw) AS raw, sum(rows_clean) AS clean,
               sum(rows_quarantined) AS quarantined, sum(rows_duplicate) AS duplicates
        FROM ingest_manifest
    """).iloc[0]
    reasons = query(data_dir, "SELECT reason, count(*) AS rows FROM quarantine GROUP BY reason ORDER BY reason")
    as_int = lambda v: 0 if pd.isna(v) else int(v)
    return {"files": as_int(totals.files), "raw": as_int(totals.raw), "clean": as_int(totals.clean),
            "quarantined": as_int(totals.quarantined), "duplicates": as_int(totals.duplicates),
            "by_reason": reasons}


def evaluation_sections(path: Path = EVALUATION_FILE,
                        wanted: tuple[str, ...] = ("Reading notes", "Summary", "Recall by incident type")) -> str:
    """The chosen sections of docs/EVALUATION.md, as markdown. The numbers live only in that file."""
    if not path.is_file():
        raise DashboardDataError(f"{path.name} not found. Run `python -m llmlens evaluate` and see PROGRESS.md.")
    text = path.read_text()
    parts = re.split(r"(?m)^## ", text)
    chosen = ["### " + part.strip() for part in parts[1:] if part.startswith(wanted)]
    if not chosen:
        raise DashboardDataError(f"No evaluation sections found in {path.name}.")
    return "\n\n".join(chosen)
