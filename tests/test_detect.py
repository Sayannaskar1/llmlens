"""Phase 3: the detector's baseline window, rules and independence from the answer file."""

import ast
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pytest

from llmlens import config, ingest
from llmlens.detect import detect

T0 = datetime(2026, 11, 1, tzinfo=timezone.utc)
COLUMNS = ("hour", "model", "calls", "ok_calls", "error_rate", "p95_latency_ms", "avg_cost_usd",
           "total_cost_usd", "avg_quality")


def hour_row(h: int, model: str = "m", calls: int = 100, latency=1000.0, cost=0.001, error=0.02, quality=0.9):
    total = None if cost is None else cost * calls
    return (T0 + timedelta(hours=h), model, calls, calls, error, latency, cost, total, quality)


def make_metrics(data_dir: Path, rows: list[tuple]) -> None:
    con = ingest.connect(data_dir)
    con.execute("CREATE OR REPLACE TABLE hourly_metrics (hour TIMESTAMPTZ, model VARCHAR, calls BIGINT, "
                "ok_calls BIGINT, error_rate DOUBLE, p95_latency_ms DOUBLE, avg_cost_usd DOUBLE, "
                "total_cost_usd DOUBLE, avg_quality DOUBLE)")
    con.executemany(f"INSERT INTO hourly_metrics VALUES ({', '.join('?' * len(COLUMNS))})", rows)
    con.close()


def query(data_dir: Path, sql: str) -> list[tuple]:
    con = ingest.connect(data_dir, read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def flags(data_dir: Path) -> set[tuple]:
    return {(h, m, t) for h, m, t in query(data_dir, "SELECT hour, model, anomaly_type FROM anomalies")}


def at(h: int) -> datetime:
    return T0 + timedelta(hours=h)


# ---------------------------------------------------------------- baseline window by time


def test_baseline_uses_time_not_rows_across_a_gap(tmp_path):
    """Hours 0-39 have p95 1000, hours 40-69 are missing, hours 70-99 have p95 100.

    For hour 100 the window is hours 28-99 BY TIME: 12 hours of 1000 and 30 of 100, median 100.
    The previous 72 ROWS would reach back to hour 0 (40 of 1000, 30 of 100), median 1000.
    """
    rows = [hour_row(h, latency=1000.0) for h in range(0, 40)]
    rows += [hour_row(h, latency=100.0) for h in range(70, 100)]
    rows += [hour_row(100, latency=250.0)]
    make_metrics(tmp_path, rows)
    detect(tmp_path)

    (baseline, earlier) = query(tmp_path, "SELECT baseline_latency, earlier_hours FROM judged_hours "
                                          f"WHERE hour = '{at(100).isoformat()}'")[0]
    assert earlier == 42
    assert baseline == 100.0
    assert (at(100), "m", "latency_spike") in flags(tmp_path)


def test_hours_after_a_long_gap_wait_for_24_hours_of_data(tmp_path):
    """Hours 0-39, then a 60-hour gap, then hours 100-140. Hour 124 is the first with 24 earlier hours."""
    rows = [hour_row(h) for h in range(0, 40)] + [hour_row(h) for h in range(100, 141)]
    make_metrics(tmp_path, rows)
    detect(tmp_path)
    judged_after_gap = [r[0] for r in query(tmp_path, "SELECT hour FROM judged_hours "
                                                      f"WHERE hour >= '{at(100).isoformat()}' ORDER BY hour")]
    assert judged_after_gap[0] == at(124)
    first_judged = query(tmp_path, "SELECT min(hour) FROM judged_hours")[0][0]
    assert first_judged == at(24)  # also at the very start


def test_no_looking_ahead(tmp_path):
    rng = np.random.default_rng(1)
    rows = [hour_row(h, latency=float(rng.normal(1000, 300)), error=float(rng.uniform(0, 0.15)),
                     quality=float(rng.normal(0.85, 0.06)), cost=float(rng.uniform(0.0005, 0.0025)))
            for h in range(200)]
    make_metrics(tmp_path, rows)
    detect(tmp_path)
    cut = at(150).isoformat()
    before_flags = query(tmp_path, f"SELECT * FROM anomalies WHERE hour < '{cut}' ORDER BY ALL")
    before_judged = query(tmp_path, f"SELECT * FROM judged_hours WHERE hour <= '{cut}' ORDER BY ALL")
    assert before_flags, "the noisy data should produce some flags to compare"

    # Change hour 150 and every later hour wildly.
    changed = rows[:150] + [hour_row(h, latency=50_000.0, error=0.9, quality=0.1, cost=1.0) for h in range(150, 200)]
    make_metrics(tmp_path, changed)
    detect(tmp_path)
    assert query(tmp_path, f"SELECT * FROM anomalies WHERE hour < '{cut}' ORDER BY ALL") == before_flags
    after_judged = query(tmp_path, f"SELECT * FROM judged_hours WHERE hour <= '{cut}' ORDER BY ALL")
    # Hour 150's own value changed, but its baseline did not: the current hour is not in its baseline.
    strip = lambda rows: [r[:2] + r[7:] for r in rows]  # drop the hour's own metric values
    assert strip(after_judged) == strip(before_judged)


# ---------------------------------------------------------------- rules


def steady(model: str, hours: int = 30, **kwargs) -> list[tuple]:
    return [hour_row(h, model=model, **kwargs) for h in range(hours)]


def test_rule_boundaries(tmp_path):
    rows = []
    cases = {  # model: (hour-30 row, expected anomaly_type or None)
        "lat_exact": (hour_row(30, "lat_exact", latency=2000.0), None),  # exactly 2x: not flagged
        "lat_above": (hour_row(30, "lat_above", latency=2000.1), "latency_spike"),
        "cost_exact": (hour_row(30, "cost_exact", cost=0.002), None),
        "cost_above": (hour_row(30, "cost_above", cost=0.00201), "cost_spike"),
        "err_below": (hour_row(30, "err_below", error=0.02 + 0.099), None),
        "err_above": (hour_row(30, "err_above", error=0.02 + 0.101), "error_spike"),
        "q_below": (hour_row(30, "q_below", quality=0.9 - 0.099), None),
        "q_above": (hour_row(30, "q_above", quality=0.9 - 0.101), "quality_drop"),
        "few_calls": (hour_row(30, "few_calls", calls=19, latency=99_999.0), None),  # not judged
        "enough_calls": (hour_row(30, "enough_calls", calls=20, latency=99_999.0), "latency_spike"),
        "null_value": (hour_row(30, "null_value", latency=None, quality=None, cost=None), None),
    }
    for model, (last, _) in cases.items():
        rows += steady(model) + [last]
    # A free local model: baseline cost 0, so the cost rule is skipped.
    rows += steady("local", cost=0.0) + [hour_row(30, "local", cost=5.0)]
    make_metrics(tmp_path, rows)
    detect(tmp_path)

    found = {m: t for h, m, t in flags(tmp_path) if h == at(30)}
    for model, (_, expected) in cases.items():
        assert found.get(model) == expected, model
    assert "local" not in found
    assert query(tmp_path, "SELECT count(*) FROM judged_hours WHERE model = 'few_calls' AND hour = "
                           f"'{at(30).isoformat()}'") == [(0,)]


def test_detect_twice_gives_the_same_tables(tmp_path):
    make_metrics(tmp_path, steady("m", hours=40) + [hour_row(40, latency=9000.0)])
    detect(tmp_path)
    first = query(tmp_path, "SELECT * FROM anomalies ORDER BY ALL")
    detect(tmp_path)
    assert query(tmp_path, "SELECT * FROM anomalies ORDER BY ALL") == first
    assert len(first) == 1


# ---------------------------------------------------------------- the answer file


def test_detect_never_uses_the_answer_file(tmp_path):
    make_metrics(tmp_path, steady("m", hours=40) + [hour_row(40, latency=9000.0)])
    detect(tmp_path)
    without_file = query(tmp_path, "SELECT * FROM anomalies ORDER BY ALL")

    (tmp_path / config.INCIDENTS_FILE_NAME).write_text("this is { not json")
    detect(tmp_path)
    assert query(tmp_path, "SELECT * FROM anomalies ORDER BY ALL") == without_file

    # The code (not its comments, which say it must not read the file) never mentions the answer file.
    python = (Path(ingest.__file__).parent / "detect.py").read_text()
    docstring = ast.get_docstring(ast.parse(python), clean=False)
    code = python.replace(docstring, "")
    sql = "\n".join(line for line in (ingest.SQL_DIR / "detect.sql").read_text().splitlines()
                    if not line.strip().startswith("--"))
    for text in (code, sql):
        assert "INCIDENTS_FILE_NAME" not in text and "injected_incidents" not in text
