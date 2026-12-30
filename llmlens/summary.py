"""Read a generated raw folder back and describe it, so the owner can check the data looks right.

Every number here is measured from the Parquet files, not taken from the generator's plan.
"""

import json
import logging
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from llmlens import config

log = logging.getLogger(__name__)


def read_raw(data_dir: Path) -> pa.Table:
    """All raw files as one table, with `source_file` and `late` columns added."""
    raw_dir = data_dir / config.RAW_DIR_NAME
    tables = []
    for path in sorted(raw_dir.glob("dt=*/*.parquet")):
        table = pq.read_table(path)
        name = str(path.relative_to(raw_dir))
        table = table.append_column("source_file", pa.array([name] * len(table)))
        table = table.append_column("late", pa.array([path.stem.endswith("-late")] * len(table)))
        tables.append(table)
    return pa.concat_tables(tables)


def summarize(data_dir: Path) -> list[str]:
    table = read_raw(data_dir)
    incidents = json.loads((data_dir / config.INCIDENTS_FILE_NAME).read_text())
    col = {name: table.column(name).to_numpy(zero_copy_only=False) for name in table.column_names}
    ts_hours = pc.cast(table.column("ts"), pa.int64()).to_numpy(zero_copy_only=False) / 3.6e9

    lines = []
    files = sorted(set(col["source_file"]))
    n_late_files = sum(f.endswith("-late.parquet") for f in files)
    lines.append(f"Files: {len(files)} in {len({f.split('/')[0] for f in files})} date folders "
                 f"({len(files) - n_late_files} main, {n_late_files} late)")
    lines.append(f"Rows: {len(table):,} total, {int((~col['late']).sum()):,} in main files, "
                 f"{int(col['late'].sum()):,} in late files")

    ids = table.column("trace_id")
    usable = pc.and_(pc.is_valid(ids), pc.not_equal(ids, ""))
    n_ids = int(pc.sum(usable).as_py())
    n_distinct = pc.count_distinct(pc.filter(ids, usable)).as_py()
    lines.append(f"Extra copies of a trace_id (duplicates): {n_ids - n_distinct:,}")

    known = np.isin(col["model"], list(config.MODEL_PROFILES))
    ok = known & (col["status"] == "ok")
    err = known & (col["status"] == "error")

    lines.append("")
    lines.append(f"{'model':<14}{'share':>7}{'error rate':>12}{'median ms (ok)':>16}{'mean quality':>14}"
                 f"{'min calls/hour':>16}")
    start_hour = np.nanmin(ts_hours)
    for model in config.MODEL_PROFILES:
        m = col["model"] == model
        share = m.sum() / known.sum()
        error_rate = (m & err).sum() / (m & (ok | err)).sum()
        median_ms = np.nanmedian(col["latency_ms"][m & ok])
        mean_q = np.nanmean(col["quality_score"][m & ok].astype(float))
        hours = np.floor(ts_hours[m & ~col["late"]] - start_hour)
        hours = hours[(hours >= 0) & (hours < 24 * 366)]
        min_calls = np.bincount(hours.astype(int)).min()
        lines.append(f"{model:<14}{share:>7.1%}{error_rate:>12.2%}{median_ms:>16,.0f}{mean_q:>14.3f}"
                     f"{min_calls:>16,}")

    lines.append("")
    lines.append(f"{'feature':<14}{'share':>7}{'median prompt':>15}{'median completion (ok)':>24}")
    has_feature = np.isin(col["feature"], config.FEATURES)
    for feature in config.FEATURES:
        f = col["feature"] == feature
        lines.append(f"{feature:<14}{f.sum() / has_feature.sum():>7.1%}"
                     f"{np.nanmedian(col['prompt_tokens'][f & ok]):>15,.0f}"
                     f"{np.nanmedian(col['completion_tokens'][f & ok]):>24,.0f}")

    error_types = col["error_type"][err]
    counts = {t: int((error_types == t).sum()) for t in config.ERROR_TYPES}
    lines.append("")
    lines.append(f"Error types: {counts}")
    unscored = np.isnan(col["quality_score"][ok].astype(float)).mean()
    lines.append(f"Ok calls without a quality score: {unscored:.1%}")

    lines.append("")
    lines.append("Incidents (inside the incident window vs. the same model at all times):")
    for inc in incidents:
        lines.append("  " + describe_incident(inc, col, ts_hours, ok, err))
    return lines


def describe_incident(inc: dict, col: dict, ts_hours: np.ndarray, ok: np.ndarray, err: np.ndarray) -> str:
    start = np.datetime64(inc["start_hour"].rstrip("Z")).astype("datetime64[h]").astype(float)
    end = np.datetime64(inc["end_hour"].rstrip("Z")).astype("datetime64[h]").astype(float)
    m = col["model"] == inc["model"]
    inside = m & (ts_hours >= start) & (ts_hours < end)
    kind = inc["type"]
    if kind == "latency_spike":
        metric = "median latency ms"
        value, normal = np.nanmedian(col["latency_ms"][inside & ok]), np.nanmedian(col["latency_ms"][m & ok])
    elif kind == "cost_spike":
        metric = "mean completion tokens"
        value = np.nanmean(col["completion_tokens"][inside & ok])
        normal = np.nanmean(col["completion_tokens"][m & ok])
    elif kind == "error_spike":
        metric = f"error rate ({inc['error_type']})"
        value = (inside & err).sum() / (inside & (ok | err)).sum()
        normal = (m & err).sum() / (m & (ok | err)).sum()
    else:
        metric = "mean quality"
        value = np.nanmean(col["quality_score"][inside & ok].astype(float))
        normal = np.nanmean(col["quality_score"][m & ok].astype(float))
    hours = int(end - start)
    return (f"#{inc['incident_id']} {kind:<14} {inc['model']:<13} {inc['start_hour']} for {hours} h: "
            f"{metric} {value:,.3f} vs {normal:,.3f}")
