"""Phase 3: flag unusual hours in hourly_metrics and write the anomalies table.

This step must never read the answer file (injected_incidents.json). Only `score` may.
"""

import logging
from pathlib import Path

from llmlens import config
from llmlens.ingest import SQL_DIR, connect, db_path
from llmlens.sql_runner import run_sql_file

log = logging.getLogger(__name__)


class DetectError(Exception):
    """A problem the owner must fix, such as metrics that were never built."""


def thresholds() -> dict:
    return {
        "min_calls": config.MIN_CALLS_TO_JUDGE,
        "min_earlier_hours": config.MIN_EARLIER_HOURS,
        "latency_ratio": config.LATENCY_SPIKE_RATIO,
        "cost_ratio": config.COST_SPIKE_RATIO,
        "error_delta": config.ERROR_SPIKE_DELTA,
        "quality_delta": config.QUALITY_DROP_DELTA,
    }


def detect(data_dir: Path) -> int:
    if not db_path(data_dir).exists():
        raise DetectError(f"No database in {data_dir}. Run ingest and transform first.")
    con = connect(data_dir)
    try:
        has_metrics = con.execute("SELECT count(*) FROM information_schema.tables "
                                  "WHERE table_name = 'hourly_metrics'").fetchone()[0]
        if not has_metrics:
            raise DetectError("hourly_metrics does not exist. Run `python -m llmlens transform` (dbt) first.")
        run_sql_file(con, SQL_DIR / "detect.sql", params=thresholds(),
                     fill={"baseline_hours": int(config.BASELINE_HOURS)})
        judged = con.execute("SELECT count(*) FROM judged_hours").fetchone()[0]
        by_type = con.execute("SELECT anomaly_type, count(*) FROM anomalies GROUP BY 1 ORDER BY 1").fetchall()
    finally:
        con.close()
    flagged = sum(n for _, n in by_type)
    log.info("Judged %d model-hours, flagged %d: %s", judged, flagged, dict(by_type))
    return flagged
