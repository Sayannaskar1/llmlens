"""Phase 5: the dbt models match hand-calculated values, accept new features and unpriced local models,
and a failing dbt test stops the pipeline before detect runs."""

import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml

from llmlens import config, evaluate as evaluate_mod, ingest
from llmlens.transform import DBT_DIR, LIVE_TABLES, TransformError, transform

T10 = datetime(2026, 11, 1, 10, tzinfo=timezone.utc)


def make_clean(data_dir: Path, rows: list[dict], prices: list[tuple] = ()) -> None:
    """Write rows straight into clean_traces (and model_prices), as ingest would have."""
    con = ingest.connect(data_dir)
    con.execute((ingest.SQL_DIR / "schema.sql").read_text())
    for price in prices:
        con.execute("INSERT INTO model_prices VALUES (?, ?, ?)", list(price))
    for i, r in enumerate(rows):
        con.execute("INSERT INTO clean_traces VALUES (?, ?, ?, ?, ?, 100, 10, ?, ?, ?, ?, ?, 'f', ?)",
                    [f"t{i}", r["ts"], r.get("source", "synthetic"), r.get("feature", "chat"),
                     r.get("model", "synth-medium"), r["latency"], r["status"],
                     None if r["status"] == "ok" else "timeout", r.get("quality"), r["cost"], T10])
    con.close()


def rows_of(data_dir: Path, sql: str) -> list[dict]:
    con = ingest.connect(data_dir, read_only=True)
    try:
        cur = con.execute(sql)
        names = [d[0] for d in cur.description]
        return [dict(zip(names, r)) for r in cur.fetchall()]
    finally:
        con.close()


def metrics(data_dir: Path) -> list[dict]:
    return rows_of(data_dir, "SELECT hour, model, calls, ok_calls, error_rate, p95_latency_ms, avg_cost_usd, "
                             "total_cost_usd, avg_quality FROM hourly_metrics ORDER BY hour, model")


# ---------------------------------------------------------------- hourly_metrics (moved from phase 3)


def test_hourly_metrics_match_hand_calculation(tmp_path):
    ok = lambda minute, latency, cost, quality: {"ts": T10 + timedelta(minutes=minute), "latency": latency,
                                                 "status": "ok", "cost": cost, "quality": quality}
    make_clean(tmp_path, [
        ok(0, 100.0, 0.001, 0.8),
        ok(10, 200.0, 0.002, None),  # unscored
        ok(20, 300.0, 0.003, 0.6),
        ok(30, 400.0, 0.004, 1.0),
        {"ts": T10 + timedelta(minutes=59, seconds=59.999), "latency": 500.0, "status": "ok", "cost": 0.005,
         "quality": 0.9},  # last moment of the 10:00 hour
        {"ts": T10 + timedelta(minutes=40), "latency": 30000.0, "status": "error", "cost": 0.0005},
        # 11:00 hour: errors only
        {"ts": T10 + timedelta(hours=1), "latency": 50.0, "status": "error", "cost": 0.0001},
        {"ts": T10 + timedelta(hours=1, minutes=5), "latency": 60.0, "status": "error", "cost": 0.0002},
        # same hour, another model
        {"ts": T10, "latency": 1000.0, "status": "ok", "cost": 0.01, "quality": 0.5, "model": "synth-large"},
    ])
    transform(tmp_path, quiet=True)
    m = metrics(tmp_path)
    assert len(m) == 3

    medium_10 = m[1]
    assert (medium_10["hour"], medium_10["model"]) == (T10, "synth-medium")
    assert medium_10["calls"] == 6 and medium_10["ok_calls"] == 5
    assert medium_10["error_rate"] == pytest.approx(1 / 6)
    # p95 of ok latencies [100, 200, 300, 400, 500]: position 0.95 * 4 = 3.8 -> 400 + 0.8 * 100 = 480.
    # The 30,000 ms error is ignored.
    assert medium_10["p95_latency_ms"] == pytest.approx(480.0)
    assert medium_10["avg_cost_usd"] == pytest.approx(0.003)  # ok calls only
    assert medium_10["total_cost_usd"] == pytest.approx(0.0155)  # all calls
    assert medium_10["avg_quality"] == pytest.approx((0.8 + 0.6 + 1.0 + 0.9) / 4)  # scored ok calls

    large_10 = m[0]
    assert large_10["model"] == "synth-large" and large_10["calls"] == 1

    errors_only = m[2]
    assert errors_only["hour"] == T10 + timedelta(hours=1)
    assert errors_only["calls"] == 2 and errors_only["ok_calls"] == 0
    assert errors_only["error_rate"] == 1.0
    assert errors_only["p95_latency_ms"] is None
    assert errors_only["avg_cost_usd"] is None
    assert errors_only["avg_quality"] is None
    assert errors_only["total_cost_usd"] == pytest.approx(0.0003)


def test_hours_are_cut_in_utc_whatever_the_machine_time_zone(tmp_path, monkeypatch):
    """10:59 UTC belongs to the 10:00 UTC hour, even if the machine runs at +05:30."""
    monkeypatch.setenv("TZ", "Asia/Kolkata")
    make_clean(tmp_path, [{"ts": T10 + timedelta(minutes=59), "latency": 1.0, "status": "ok", "cost": 0.0}])
    transform(tmp_path, quiet=True)
    assert [r["hour"] for r in metrics(tmp_path)] == [T10]


def test_transform_twice_gives_the_same_tables(tmp_path):
    make_clean(tmp_path, [{"ts": T10, "latency": 100.0, "status": "ok", "cost": 0.001, "quality": 0.7}])
    transform(tmp_path, quiet=True)
    first = metrics(tmp_path), rows_of(tmp_path, "SELECT * FROM daily_cost")
    transform(tmp_path, quiet=True)
    assert (metrics(tmp_path), rows_of(tmp_path, "SELECT * FROM daily_cost")) == first


def test_transform_without_database(tmp_path):
    with pytest.raises(TransformError, match="No database"):
        transform(tmp_path)


# ---------------------------------------------------------------- facts and dimensions


def test_new_features_and_unpriced_local_models_are_kept_and_cost_is_not_recalculated(tmp_path):
    make_clean(tmp_path, [
        {"ts": T10, "latency": 100.0, "status": "ok", "cost": 0.0123, "model": "synth-small"},
        # Price in model_prices is now different from the one used at load: cost must stay 0.0123.
        {"ts": T10, "latency": 900.0, "status": "ok", "cost": 0.0, "model": "llama3.2:1b",
         "source": "ollama", "feature": "brand_new_feature"},
    ], prices=[("synth-small", 999.0, 999.0)])
    transform(tmp_path, quiet=True)

    dims = {r["model"]: r for r in rows_of(tmp_path, "SELECT * FROM dim_model")}
    assert dims["llama3.2:1b"]["is_priced"] is False and dims["llama3.2:1b"]["is_local"] is True
    assert dims["llama3.2:1b"]["input_price"] is None
    assert dims["synth-small"]["is_priced"] is True and dims["synth-small"]["is_local"] is False

    features = {r["feature"]: r["is_known"] for r in rows_of(tmp_path, "SELECT * FROM dim_feature")}
    assert features == {"chat": True, "brand_new_feature": False}

    cost = {r["model"]: r["cost_usd"] for r in rows_of(tmp_path, "SELECT model, cost_usd FROM fct_llm_calls")}
    assert cost == {"synth-small": 0.0123, "llama3.2:1b": 0.0}


def test_known_features_match_the_generator():
    project = yaml.safe_load((DBT_DIR / "dbt_project.yml").read_text())
    assert sorted(project["vars"]["known_features"]) == sorted(config.FEATURES)


def test_dbt_project_has_every_required_kind_of_test():
    schema = (DBT_DIR / "models" / "schema.yml").read_text()
    for kind in ("unique", "not_null", "accepted_values", "relationships", "unique_combination"):
        assert kind in schema, kind
    assert (DBT_DIR / "tests" / "totals_match_clean_traces.sql").exists()


def test_dbt_usage_statistics_are_off():
    project = yaml.safe_load((DBT_DIR / "dbt_project.yml").read_text())
    assert project["flags"]["send_anonymous_usage_stats"] is False


# ---------------------------------------------------------------- a failing dbt test stops the pipeline


def corrupt(data_dir: Path) -> None:
    """A bad value that ingest would never let through, as if ingest had a bug."""
    con = ingest.connect(data_dir)
    con.execute("UPDATE clean_traces SET status = 'cancelled' WHERE trace_id = 't0'")
    con.close()


def test_failing_dbt_test_stops_the_shell_pipeline_before_detect(tmp_path):
    make_clean(tmp_path, [{"ts": T10, "latency": 100.0, "status": "ok", "cost": 0.001}])
    corrupt(tmp_path)
    cli = f"{sys.executable} -m llmlens"
    result = subprocess.run(f"{cli} transform --data-dir {tmp_path} && {cli} detect --data-dir {tmp_path}",
                            shell=True, capture_output=True, text=True, cwd=config.PROJECT_ROOT)
    assert result.returncode != 0
    assert "accepted_values_fct_llm_calls_status" in result.stdout
    assert "detect was NOT run" in result.stderr
    tables = {r["table_name"] for r in rows_of(tmp_path, "SELECT table_name FROM information_schema.tables")}
    assert "anomalies" not in tables and "judged_hours" not in tables


def test_failing_dbt_test_stops_evaluate_before_detect(tmp_path, monkeypatch):
    real_ingest = evaluate_mod.ingest
    detect_calls = []

    def ingest_then_corrupt(data_dir, ingested_at):
        real_ingest(data_dir, ingested_at=ingested_at)
        con = ingest.connect(data_dir)
        con.execute("UPDATE clean_traces SET status = 'cancelled' "
                    "WHERE trace_id = (SELECT min(trace_id) FROM clean_traces)")
        con.close()

    monkeypatch.setattr(evaluate_mod, "ingest", ingest_then_corrupt)
    monkeypatch.setattr(evaluate_mod, "detect", lambda data_dir: detect_calls.append(data_dir))
    with pytest.raises(TransformError, match="detect was NOT run"):
        evaluate_mod.evaluate(tmp_path, seeds=[1], strengths=[1.0], rows=5_000, days=10)
    assert detect_calls == []


# ---------------------------------------------------------------- publishing: all old or all new


def steady_rows(start: datetime, hours: int, per_hour: int = 25) -> list[dict]:
    """Enough calls per hour for detect to judge, so anomalies and judged_hours have content."""
    return [{"ts": start + timedelta(hours=h, minutes=m * 2), "latency": 100.0 + m, "status": "ok",
             "cost": 0.001, "quality": 0.8} for h in range(hours) for m in range(per_hour)]


def live_snapshot(data_dir: Path) -> dict:
    """Every table and view in the live schema with all its rows, except clean_traces."""
    con = ingest.connect(data_dir, read_only=True)
    try:
        names = [r[0] for r in con.execute("SELECT table_name FROM information_schema.tables "
                                           "WHERE table_schema = 'main' AND table_name <> 'clean_traces' "
                                           "ORDER BY 1").fetchall()]
        return {n: sorted(con.execute(f"SELECT * FROM main.{n}").fetchall(), key=repr) for n in names}
    finally:
        con.close()


def add_calls(data_dir: Path, rows: list[dict], prefix: str) -> None:
    con = ingest.connect(data_dir)
    for i, r in enumerate(rows):
        con.execute("INSERT INTO clean_traces VALUES (?, ?, 'synthetic', 'chat', 'synth-medium', 100, 10, ?, "
                    "'ok', NULL, 0.8, 0.002, 'f', ?)", [f"{prefix}{i}", r["ts"], r["latency"], T10])
    con.close()


@pytest.fixture
def published(tmp_path) -> Path:
    """A folder after a good transform and detect: live metrics plus flags."""
    from llmlens.detect import detect
    make_clean(tmp_path, steady_rows(T10, hours=30))
    transform(tmp_path, quiet=True)
    detect(tmp_path)
    before = live_snapshot(tmp_path)
    assert {"anomalies", "judged_hours", *LIVE_TABLES} <= set(before) and before["judged_hours"]
    return tmp_path


def test_failing_dbt_test_leaves_every_live_table_unchanged(published):
    before = live_snapshot(published)
    con = ingest.connect(published)
    con.execute("UPDATE clean_traces SET status = 'cancelled' WHERE trace_id = 't0'")
    con.close()
    with pytest.raises(TransformError, match="live tables were NOT changed"):
        transform(published, quiet=True)
    assert live_snapshot(published) == before


def test_crash_during_publishing_leaves_every_live_table_unchanged(published):
    """A real crash: the process dies (os._exit) after 2 of the 5 tables were copied, before COMMIT."""
    add_calls(published, steady_rows(T10 + timedelta(hours=30), hours=2), prefix="new")
    before = live_snapshot(published)
    script = (
        "import os, sys\n"
        "from pathlib import Path\n"
        "from llmlens import transform as t\n"
        "copied = []\n"
        "def crash(table):\n"
        "    copied.append(table)\n"
        "    if len(copied) == 2:\n"
        "        os._exit(9)\n"
        "t.publish_step = crash\n"
        "t.transform(Path(sys.argv[1]), quiet=True)\n")
    result = subprocess.run([sys.executable, "-c", script, str(published)], cwd=config.PROJECT_ROOT)
    assert result.returncode == 9
    assert live_snapshot(published) == before


def test_error_during_publishing_rolls_back(published, monkeypatch):
    from llmlens import transform as t
    add_calls(published, steady_rows(T10 + timedelta(hours=30), hours=2), prefix="new")
    before = live_snapshot(published)

    def fail_on_metrics(table):
        if table == "hourly_metrics":
            raise RuntimeError("disk full")

    monkeypatch.setattr(t, "publish_step", fail_on_metrics)
    with pytest.raises(RuntimeError, match="disk full"):
        transform(published, quiet=True)
    assert live_snapshot(published) == before


def test_good_run_replaces_every_live_table_and_removes_old_flags(published):
    old = live_snapshot(published)
    add_calls(published, steady_rows(T10 + timedelta(hours=30), hours=2), prefix="new")
    transform(published, quiet=True)
    new = live_snapshot(published)
    for table in ("fct_llm_calls", "dim_model", "dim_feature", "hourly_metrics", "daily_cost"):
        assert new[table] != old[table], table
    assert len(new["fct_llm_calls"]) == 32 * 25
    assert sum(r[2] for r in new["hourly_metrics"]) == 32 * 25  # calls column
    assert "anomalies" not in new and "judged_hours" not in new  # run detect again
    assert "stg_traces" not in new  # the internal view stays out of the live schema
    con = ingest.connect(published, read_only=True)
    schemas = {r[0] for r in con.execute("SELECT schema_name FROM duckdb_schemas()").fetchall()}
    con.close()
    assert "staging" not in schemas  # cleaned up after a good publish
