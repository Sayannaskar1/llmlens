"""Phase 4: the dashboard's numbers equal direct SQL, and the page never shows an error screen."""

from datetime import date, datetime, timezone
from pathlib import Path

import duckdb
import numpy as np
import pytest
from streamlit.testing.v1 import AppTest

from llmlens import config, dashboard_data as dd, generate, ingest
from llmlens.detect import detect
from llmlens.transform import transform

NOW = datetime(2026, 12, 1, tzinfo=timezone.utc)
DASHBOARD = str(config.PROJECT_ROOT / "dashboard.py")
START, END = date(2026, 11, 21), date(2026, 11, 30)  # the 10 generated days


@pytest.fixture(scope="module")
def root(tmp_path_factory) -> Path:
    """A data root with one small, fully processed dataset in dev/."""
    root = tmp_path_factory.mktemp("root")
    data_dir = root / "dev"
    generate.generate(generate.Settings(rows=60_000, days=10, end_date=END, seed=42, data_dir=data_dir))
    ingest.ingest(data_dir, NOW)
    transform(data_dir, quiet=True)
    detect(data_dir)
    return root


def sql(data_dir: Path, text: str):
    con = duckdb.connect(str(data_dir / "llmlens.duckdb"), read_only=True)
    try:
        return con.execute(text).fetchall()
    finally:
        con.close()


# ---------------------------------------------------------------- numbers equal SQL


def test_headline_equals_sql_and_p95_comes_from_calls(root):
    data_dir = root / "dev"
    head = dd.headline(data_dir, START, END, ["synth-small", "synth-medium", "synth-large"])
    calls, cost, errors = sql(data_dir, "SELECT count(*), sum(cost_usd), count(*) FILTER (WHERE status = 'error') "
                                        "FROM clean_traces")[0]
    assert head["calls"] == calls
    assert head["total_cost_usd"] == pytest.approx(cost)
    assert head["error_rate"] == pytest.approx(errors / calls)

    ok_latency = np.array([r[0] for r in sql(data_dir, "SELECT latency_ms FROM clean_traces WHERE status = 'ok'")])
    assert head["p95_latency_ms"] == pytest.approx(np.percentile(ok_latency, 95))  # linear, like quantile_cont
    mean_of_hourly = sql(data_dir, "SELECT avg(p95_latency_ms) FROM hourly_metrics")[0][0]
    assert abs(head["p95_latency_ms"] - mean_of_hourly) > 1  # averaging hourly p95 would give another number


def test_filters_change_the_numbers_like_sql(root):
    data_dir = root / "dev"
    head = dd.headline(data_dir, date(2026, 11, 25), date(2026, 11, 25), ["synth-large"])
    expected = sql(data_dir, "SELECT count(*) FROM clean_traces WHERE model = 'synth-large' "
                             "AND ts >= '2026-11-25 00:00:00+00' AND ts < '2026-11-26 00:00:00+00'")[0][0]
    assert head["calls"] == expected > 0


def test_hourly_anomalies_and_data_quality_equal_sql(root):
    data_dir = root / "dev"
    everything = ["synth-small", "synth-medium", "synth-large"]
    hours = dd.hourly(data_dir, START, END, everything)
    assert len(hours) == sql(data_dir, "SELECT count(*) FROM hourly_metrics")[0][0]
    flagged_cells = sum(int(hours[f"flag_{kind}"].sum()) for _, _, kind in dd.CHARTS.values())
    assert flagged_cells == sql(data_dir, "SELECT count(*) FROM anomalies")[0][0]
    assert len(dd.anomalies(data_dir, START, END, everything)) == flagged_cells
    judged_baseline = sql(data_dir, "SELECT count(baseline_latency) FROM judged_hours")[0][0]
    assert int(hours.baseline_latency.notna().sum()) == judged_baseline

    q = dd.data_quality(data_dir)
    raw, clean, quar, dup = sql(data_dir, "SELECT sum(rows_raw), sum(rows_clean), sum(rows_quarantined), "
                                          "sum(rows_duplicate) FROM ingest_manifest")[0]
    assert (q["raw"], q["clean"], q["quarantined"], q["duplicates"]) == (raw, clean, quar, dup)
    assert int(q["by_reason"]["rows"].sum()) == quar


def test_no_models_gives_empty_results_not_errors(root):
    data_dir = root / "dev"
    assert dd.headline(data_dir, START, END, [])["calls"] == 0
    assert dd.hourly(data_dir, START, END, []).empty
    assert dd.anomalies(data_dir, START, END, []).empty


def test_evaluation_text_comes_from_the_markdown_file(tmp_path):
    doc = tmp_path / "EVALUATION.md"
    doc.write_text("# Report\n\n## Reading notes\n\nNote A.\n\n## Summary, per strength\n\n| a |\n\n"
                   "## Recall by incident type\n\nR.\n\n## Strength 1.0, per seed\n\nnot shown\n")
    text = dd.evaluation_sections(doc)
    assert "Note A." in text and "| a |" in text and "R." in text
    assert "not shown" not in text
    real = dd.evaluation_sections()  # the committed docs/EVALUATION.md
    assert "one flag only" in real and "10,440 distinct judged model-hours" in real


# ---------------------------------------------------------------- the page itself


def run_page(monkeypatch, root: Path) -> AppTest:
    monkeypatch.setenv("LLMLENS_DATA_ROOT", str(root))
    return AppTest.from_file(DASHBOARD, default_timeout=60).run()


def test_page_shows_everything_and_matches_the_data(monkeypatch, root):
    at = run_page(monkeypatch, root)
    assert not at.exception
    assert "Synthetic data" in at.warning[0].value
    metrics = {m.label: m.value for m in at.metric}
    head = dd.headline(root / "dev", START, END, ["synth-large", "synth-medium", "synth-small"])
    assert metrics["Calls"] == f"{head['calls']:,}"
    assert metrics["p95 latency (ok calls)"] == f"{head['p95_latency_ms']:,.0f} ms"
    assert any("one flag only" in m.value for m in at.markdown)  # evaluation section rendered


def test_page_with_no_models_selected(monkeypatch, root):
    at = run_page(monkeypatch, root)
    at.sidebar.multiselect[0].set_value([]).run()
    assert not at.exception
    assert any("No model selected" in i.value for i in at.info)


def test_page_with_no_datasets(monkeypatch, tmp_path):
    at = run_page(monkeypatch, tmp_path)
    assert not at.exception
    assert any("No dataset" in i.value for i in at.info)


def test_page_when_metrics_were_never_built(monkeypatch, tmp_path):
    data_dir = tmp_path / "dev"
    generate.generate(generate.Settings(rows=5_000, days=10, end_date=END, seed=1, data_dir=data_dir))
    ingest.ingest(data_dir, NOW)  # no transform, no detect
    at = run_page(monkeypatch, tmp_path)
    assert not at.exception
    assert any("missing" in i.value for i in at.info)


def test_page_after_transform_without_detect_says_run_detect(monkeypatch, tmp_path):
    """transform removes the old flags with the old metrics, so the page asks for detect."""
    data_dir = tmp_path / "dev"
    generate.generate(generate.Settings(rows=5_000, days=10, end_date=END, seed=1, data_dir=data_dir))
    ingest.ingest(data_dir, NOW)
    transform(data_dir, quiet=True)  # no detect
    at = run_page(monkeypatch, tmp_path)
    assert not at.exception
    assert any("python -m llmlens detect" in i.value and "rebuilt" in i.value for i in at.info)


def test_page_when_the_pipeline_is_writing(monkeypatch, tmp_path, root):
    """Another process holds DuckDB's write lock, like a running ingest."""
    import shutil
    import subprocess
    import sys
    import time

    shutil.copytree(root / "dev", tmp_path / "dev")
    db = tmp_path / "dev" / "llmlens.duckdb"
    holder = subprocess.Popen([sys.executable, "-c", f"import duckdb, time; c = duckdb.connect({str(db)!r}); "
                               "print('locked', flush=True); time.sleep(60)"], stdout=subprocess.PIPE, text=True)
    try:
        assert holder.stdout.readline().strip() == "locked"
        at = run_page(monkeypatch, tmp_path)
        assert not at.exception
        assert any("busy" in i.value for i in at.info)
    finally:
        holder.kill()
        holder.wait()
