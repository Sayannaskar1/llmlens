"""Phase 2 tests: ingestion is correct, idempotent and crash-safe.

Hand-made rows for the rules, small generated data for the rest. Never data/dev.
"""

import math
import shutil
import subprocess
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from llmlens import config, generate, ingest
from llmlens.check import run_checks
from llmlens.generate import Settings
from llmlens.ingest import IngestError

NOW = datetime(2026, 12, 1, tzinfo=timezone.utc)  # fixed ingestion time
TS = datetime(2026, 11, 1, 10, 0, tzinfo=timezone.utc)


# ---------------------------------------------------------------- helpers


def row(**overrides) -> dict:
    """A valid raw row. Override fields to make it bad."""
    base = {
        "trace_id": "t-1", "ts": TS, "source": "synthetic", "feature": "chat", "model": "synth-medium",
        "prompt_tokens": 1000, "completion_tokens": 500, "latency_ms": 1200.0, "status": "ok",
        "error_type": None, "quality_score": 0.9,
    }
    base.update(overrides)
    return base


def write_raw(data_dir: Path, name: str, rows: list[dict]) -> Path:
    path = data_dir / "raw" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=config.RAW_SCHEMA), path)
    return path


def query(data_dir: Path, sql: str) -> list[tuple]:
    con = duckdb.connect(str(data_dir / "llmlens.duckdb"), read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def snapshot(data_dir: Path) -> dict[str, list[tuple]]:
    """Every table, sorted, without ingested_at."""
    keys = {"clean_traces": "trace_id", "quarantine": "source_file, row_number",
            "ingest_manifest": "source_file"}
    return {t: query(data_dir, f"SELECT * EXCLUDE (ingested_at) FROM {t} ORDER BY {k}") for t, k in keys.items()}


@pytest.fixture(scope="module")
def generated_raw(tmp_path_factory) -> Path:
    """5,000 generated rows, written once. Tests copy the raw folder."""
    data_dir = tmp_path_factory.mktemp("gen")
    generate.generate(Settings(rows=5_000, days=30, end_date=date(2026, 11, 30), seed=42, data_dir=data_dir))
    return data_dir / "raw"


def copy_raw(generated_raw: Path, data_dir: Path) -> Path:
    shutil.copytree(generated_raw, data_dir / "raw")
    return data_dir


# ---------------------------------------------------------------- validation rules


def test_every_rule_and_rule_order(tmp_path):
    cases = [  # (row, expected reason or None for valid)
        (row(trace_id=None), "missing_trace_id"),
        (row(trace_id=""), "missing_trace_id"),
        (row(trace_id="a", ts=None), "missing_ts"),
        (row(trace_id="b", ts=datetime(2026, 12, 2, 0, 0, 1, tzinfo=timezone.utc)), "future_ts"),
        (row(trace_id="c", source=None), "invalid_source"),
        (row(trace_id="d", source="other"), "invalid_source"),
        (row(trace_id="e", feature=None), "missing_feature"),
        (row(trace_id="f", feature=""), "missing_feature"),
        (row(trace_id="g", model=None), "unknown_model"),
        (row(trace_id="h", model="synth-unknown"), "unknown_model"),
        (row(trace_id="i", prompt_tokens=None), "invalid_tokens"),
        (row(trace_id="j", completion_tokens=-1), "invalid_tokens"),
        (row(trace_id="k", latency_ms=None), "invalid_latency"),
        (row(trace_id="l", latency_ms=0.0), "invalid_latency"),
        (row(trace_id="m", latency_ms=-5.0), "invalid_latency"),
        (row(trace_id="n", latency_ms=math.nan), "invalid_latency"),
        (row(trace_id="o", latency_ms=math.inf), "invalid_latency"),
        (row(trace_id="p", latency_ms=-math.inf), "invalid_latency"),
        (row(trace_id="q", status=None), "invalid_status"),
        (row(trace_id="r", status="pending"), "invalid_status"),
        (row(trace_id="s", quality_score=1.5), "invalid_quality"),
        (row(trace_id="t", quality_score=-0.2), "invalid_quality"),
        (row(trace_id="u", quality_score=math.nan), "invalid_quality"),
        (row(trace_id="v", status="ok", error_type="timeout"), "inconsistent_error"),
        (row(trace_id="w", status="error", error_type=None, quality_score=None), "inconsistent_error"),
        # Two faults: the earlier rule wins.
        (row(trace_id="x", ts=None, model="synth-unknown", latency_ms=math.nan), "missing_ts"),
        (row(trace_id="y", status=None, error_type="timeout"), "invalid_status"),
        # Allowed by the phase 2 decisions.
        (row(trace_id="z1", status="error", error_type="timeout", completion_tokens=40, quality_score=None), None),
        (row(trace_id="z2", feature="brand_new_feature"), None),
        (row(trace_id="z3", source="ollama", model="llama3.2:1b"), None),
        (row(trace_id="z4", quality_score=None), None),
        (row(trace_id="z5", ts=datetime(2026, 12, 2, tzinfo=timezone.utc)), None),  # exactly 1 day ahead
    ]
    write_raw(tmp_path, "dt=2026-11-01/part-hand-1-main.parquet", [r for r, _ in cases])
    ingest.ingest(tmp_path, NOW)

    reasons = dict(query(tmp_path, "SELECT row_number, reason FROM quarantine"))
    clean = {r[0] for r in query(tmp_path, "SELECT trace_id FROM clean_traces")}
    for position, (r, expected) in enumerate(cases):
        if expected is None:
            assert r["trace_id"] in clean, r
            assert position not in reasons
        else:
            assert reasons.get(position) == expected, r
    assert len(clean) == 5


def test_quarantine_keeps_the_row_as_it_arrived(tmp_path):
    bad = row(trace_id="bad", latency_ms=-5.0, feature="search")
    write_raw(tmp_path, "dt=2026-11-01/part-hand-1-main.parquet", [row(), bad])
    ingest.ingest(tmp_path, NOW)
    (q,) = query(tmp_path, "SELECT trace_id, feature, latency_ms, reason, source_file, row_number FROM quarantine")
    assert q == ("bad", "search", -5.0, "invalid_latency", "dt=2026-11-01/part-hand-1-main.parquet", 1)


def test_future_ts_uses_the_given_ingestion_time(tmp_path):
    rows = [row(ts=datetime(2026, 12, 5, tzinfo=timezone.utc))]
    early, late = tmp_path / "early", tmp_path / "late"
    write_raw(early, "dt=2026-12-05/part-x-1-main.parquet", rows)
    write_raw(late, "dt=2026-12-05/part-x-1-main.parquet", rows)
    ingest.ingest(early, datetime(2026, 12, 1, tzinfo=timezone.utc))
    ingest.ingest(late, datetime(2026, 12, 10, tzinfo=timezone.utc))
    assert query(early, "SELECT reason FROM quarantine") == [("future_ts",)]
    assert query(late, "SELECT count(*) FROM clean_traces") == [(1,)]


# ---------------------------------------------------------------- cost


def test_cost_formula(tmp_path):
    write_raw(tmp_path, "dt=2026-11-01/part-hand-1-main.parquet", [
        row(trace_id="medium"),  # (1000 * 1.00 + 500 * 4.00) / 1e6
        row(trace_id="large", model="synth-large", prompt_tokens=2000, completion_tokens=100),  # (2000*5 + 100*20)/1e6
        row(trace_id="failed", status="error", error_type="timeout", completion_tokens=0, quality_score=None),
        row(trace_id="local", source="ollama", model="llama3.2:1b"),
    ])
    ingest.ingest(tmp_path, NOW)
    cost = dict(query(tmp_path, "SELECT trace_id, cost_usd FROM clean_traces"))
    assert cost["medium"] == pytest.approx(0.003)
    assert cost["large"] == pytest.approx(0.012)
    assert cost["failed"] == pytest.approx(0.001)  # a failed call still pays for its prompt
    assert cost["local"] == 0.0


def test_prices_are_fixed_when_a_row_is_loaded(tmp_path, monkeypatch):
    write_raw(tmp_path, "dt=2026-11-01/part-a-1-main.parquet", [row(trace_id="old")])
    ingest.ingest(tmp_path, NOW)

    monkeypatch.setattr(config, "load_prices", lambda: {"synth-medium": (10.0, 40.0)})
    write_raw(tmp_path, "dt=2026-11-02/part-a-1-main.parquet", [row(trace_id="new")])
    ingest.ingest(tmp_path, NOW)

    cost = dict(query(tmp_path, "SELECT trace_id, cost_usd FROM clean_traces"))
    assert cost["old"] == pytest.approx(0.003)
    assert cost["new"] == pytest.approx(0.03)


# ---------------------------------------------------------------- duplicates


def test_duplicates_in_the_same_file_and_in_a_later_file(tmp_path):
    write_raw(tmp_path, "dt=2026-11-01/part-a-1-main.parquet", [
        row(trace_id="A"), row(trace_id="B"), row(trace_id="A"),
        row(trace_id="D", latency_ms=100.0), row(trace_id="D", latency_ms=999.0),  # differ: keep first
        row(trace_id="Q", latency_ms=-1.0),  # bad row, not a duplicate
    ])
    write_raw(tmp_path, "dt=2026-11-01/part-a-2-late.parquet", [
        row(trace_id="A"), row(trace_id="B", latency_ms=555.0),  # already loaded: keep the loaded one
        row(trace_id="C"),
    ])
    ingest.ingest(tmp_path, NOW)

    assert dict(query(tmp_path, "SELECT trace_id, latency_ms FROM clean_traces")) == {
        "A": 1200.0, "B": 1200.0, "C": 1200.0, "D": 100.0}
    manifest = query(tmp_path, "SELECT source_file, rows_raw, rows_clean, rows_quarantined, rows_duplicate "
                               "FROM ingest_manifest ORDER BY source_file")
    assert manifest == [
        ("dt=2026-11-01/part-a-1-main.parquet", 6, 3, 1, 2),
        ("dt=2026-11-01/part-a-2-late.parquet", 3, 1, 0, 2),
    ]


# ---------------------------------------------------------------- whole runs on generated data


def test_every_file_reconciles_and_check_passes(generated_raw, tmp_path):
    data_dir = copy_raw(generated_raw, tmp_path)
    ingest.ingest(data_dir, NOW)
    bad = query(data_dir, "SELECT source_file FROM ingest_manifest "
                          "WHERE rows_raw <> rows_clean + rows_quarantined + rows_duplicate")
    assert bad == []
    checks = run_checks(data_dir, expect_clean=4975, expect_quarantined=25, expect_duplicates=50)
    assert [c.name for c in checks if not c.ok] == []


def test_second_run_loads_nothing_and_changes_nothing(generated_raw, tmp_path):
    data_dir = copy_raw(generated_raw, tmp_path)
    ingest.ingest(data_dir, NOW)
    before = snapshot(data_dir)
    assert ingest.ingest(data_dir, NOW) == []
    assert snapshot(data_dir) == before


def test_crash_before_commit_then_rerun_matches_a_clean_run(generated_raw, tmp_path, monkeypatch):
    clean_run = copy_raw(generated_raw, tmp_path / "clean")
    ingest.ingest(clean_run, NOW)

    crashed = copy_raw(generated_raw, tmp_path / "crashed")
    calls = {"n": 0}

    def crash_on_third_file(source_file):
        calls["n"] += 1
        if calls["n"] == 3:
            raise RuntimeError("simulated crash just before COMMIT")

    monkeypatch.setattr(ingest, "_before_commit", crash_on_third_file)
    with pytest.raises(RuntimeError, match="simulated crash"):
        ingest.ingest(crashed, NOW)

    # Two files are loaded, and nothing at all from the third.
    loaded = [r[0] for r in query(crashed, "SELECT source_file FROM ingest_manifest ORDER BY 1")]
    assert len(loaded) == 2
    third = sorted(p.relative_to(crashed / "raw").as_posix() for p in (crashed / "raw").glob("dt=*/*.parquet"))[2]
    assert third not in loaded
    for table in ("clean_traces", "quarantine"):
        assert query(crashed, f"SELECT count(*) FROM {table} WHERE source_file = '{third}'") == [(0,)]

    monkeypatch.setattr(ingest, "_before_commit", lambda source_file: None)
    ingest.ingest(crashed, NOW)
    assert snapshot(crashed) == snapshot(clean_run)


# ---------------------------------------------------------------- failures


def test_changed_raw_file_fails_loudly(tmp_path):
    path = write_raw(tmp_path, "dt=2026-11-01/part-a-1-main.parquet", [row(trace_id="A")])
    ingest.ingest(tmp_path, NOW)
    before = snapshot(tmp_path)

    pq.write_table(pa.Table.from_pylist([row(trace_id="A"), row(trace_id="B")], schema=config.RAW_SCHEMA), path)
    with pytest.raises(IngestError, match="changed after it was loaded"):
        ingest.ingest(tmp_path, NOW)
    assert snapshot(tmp_path) == before


def test_wrong_schema_stops_the_run_and_earlier_files_stay_loaded(tmp_path):
    write_raw(tmp_path, "dt=2026-11-01/part-a-1-main.parquet", [row(trace_id="A")])
    wrong = tmp_path / "raw" / "dt=2026-11-02" / "part-a-1-main.parquet"
    wrong.parent.mkdir(parents=True)
    pq.write_table(pa.table({"trace_id": ["B"], "latency_ms": [1.0]}), wrong)
    write_raw(tmp_path, "dt=2026-11-03/part-a-1-main.parquet", [row(trace_id="C")])

    with pytest.raises(IngestError, match="wrong schema"):
        ingest.ingest(tmp_path, NOW)
    assert query(tmp_path, "SELECT source_file FROM ingest_manifest") == [("dt=2026-11-01/part-a-1-main.parquet",)]
    assert query(tmp_path, "SELECT trace_id FROM clean_traces") == [("A",)]


def test_unreadable_file_fails_with_a_clear_error(tmp_path):
    broken = tmp_path / "raw" / "dt=2026-11-01" / "part-a-1-main.parquet"
    broken.parent.mkdir(parents=True)
    broken.write_bytes(b"this is not parquet")
    with pytest.raises(IngestError, match="cannot be read as Parquet"):
        ingest.ingest(tmp_path, NOW)


def test_only_raw_date_folders_are_loaded(tmp_path):
    write_raw(tmp_path, "dt=2026-11-01/part-a-1-main.parquet", [row(trace_id="real")])
    # Things that must be ignored:
    tmp_file = tmp_path / "_tmp" / "raw" / "dt=2026-11-01" / "part-a-1-main.parquet"
    tmp_file.parent.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist([row(trace_id="from_tmp")], schema=config.RAW_SCHEMA), tmp_file)
    write_raw(tmp_path, "stray.parquet", [row(trace_id="stray")])  # not in a dt= folder
    write_raw(tmp_path, "other/part-a-1-main.parquet", [row(trace_id="other")])  # not a dt= folder
    (tmp_path / "raw" / ".DS_Store").write_bytes(b"\x00junk")
    (tmp_path / "raw" / "dt=2026-11-01" / ".DS_Store").write_bytes(b"\x00junk")
    (tmp_path / "raw" / "dt=2026-11-01" / "._part-a-1-main.parquet").write_bytes(b"\x00junk")  # macOS copy file
    (tmp_path / "raw" / "dt=2026-11-01" / "notes.txt").write_text("hello")

    ingest.ingest(tmp_path, NOW)
    assert query(tmp_path, "SELECT trace_id FROM clean_traces") == [("real",)]
    assert query(tmp_path, "SELECT source_file FROM ingest_manifest") == [("dt=2026-11-01/part-a-1-main.parquet",)]


def test_missing_raw_folder(tmp_path):
    with pytest.raises(IngestError, match="No raw folder"):
        ingest.ingest(tmp_path, NOW)


# ---------------------------------------------------------------- command line


def test_command_line_ingest_and_check(generated_raw, tmp_path):
    data_dir = copy_raw(generated_raw, tmp_path)
    run = lambda *args: subprocess.run([sys.executable, "-m", "llmlens", *args, "--data-dir", str(data_dir)],
                                       capture_output=True, text=True, cwd=config.PROJECT_ROOT)
    assert run("ingest").returncode == 0
    good = run("check", "--expect-clean", "4975", "--expect-quarantined", "25", "--expect-duplicates", "50")
    assert good.returncode == 0, good.stderr
    wrong = run("check", "--expect-clean", "4976")
    assert wrong.returncode == 1
    assert "FAIL" in wrong.stderr


def nan_regression_rows() -> list[dict]:
    """NaN in latency and in quality, among normal rows, so the file's min/max statistics are finite."""
    return [row(trace_id="ok-1", latency_ms=800.0, quality_score=0.7),
            row(trace_id="nan-latency", latency_ms=math.nan),
            row(trace_id="ok-2", latency_ms=1500.0, quality_score=0.95),
            row(trace_id="nan-quality", quality_score=math.nan),
            row(trace_id="ok-3", latency_ms=2200.0, quality_score=None)]


def test_nan_is_quarantined_when_parquet_statistics_leave_nan_out(tmp_path):
    """Regression: DuckDB 2.0.1 dropped isnan() when the Parquet min/max statistics were finite
    (DECISIONS 52). The fix turns off one optimizer for the staging query only."""
    path = write_raw(tmp_path, "dt=2026-11-01/part-a-1-main.parquet", nan_regression_rows())
    stats = {pq.read_metadata(path).schema.column(i).name: pq.read_metadata(path).row_group(0).column(i).statistics
             for i in range(len(config.RAW_SCHEMA))}
    for column in ("latency_ms", "quality_score"):  # the file really triggers the bug: no NaN in min/max
        assert math.isfinite(stats[column].min) and math.isfinite(stats[column].max), column

    ingest.ingest(tmp_path, NOW)
    assert query(tmp_path, "SELECT trace_id, reason FROM quarantine ORDER BY row_number") == [
        ("nan-latency", "invalid_latency"), ("nan-quality", "invalid_quality")]
    assert query(tmp_path, "SELECT trace_id FROM clean_traces ORDER BY trace_id") == [("ok-1",), ("ok-2",), ("ok-3",)]


def test_staging_restores_the_optimizer_setting_even_when_it_fails(tmp_path):
    con = duckdb.connect()
    con.execute("SET disabled_optimizers = 'join_order'")
    with pytest.raises(duckdb.Error):
        ingest.stage(con, tmp_path / "missing.parquet", NOW)
    assert con.execute("SELECT current_setting('disabled_optimizers')").fetchone()[0] == "join_order"
    con.close()
