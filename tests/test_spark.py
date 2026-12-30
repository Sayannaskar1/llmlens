"""Phase 6: the Spark + Iceberg clean step gives the same results as the DuckDB one, survives a crash
between table writes, and the rest of the pipeline reads it.

Every test here is marked `spark` and shares one Spark session (tests/conftest.py).
Run the fast tests without them: pytest -m "not spark"
"""

import math
import shutil
import socket
import subprocess
import sys
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from streamlit.testing.v1 import AppTest

from llmlens import clean_layer, config, dashboard_data as dd, generate, ingest
from llmlens.check import run_checks
from llmlens.detect import detect
from llmlens.ingest import IngestError
from llmlens.score import score
from llmlens.spark import ingest as spark_ingest
from llmlens.transform import transform

pytestmark = pytest.mark.spark

NOW = datetime(2026, 12, 1, tzinfo=timezone.utc)
TS = datetime(2026, 11, 1, 10, 0, tzinfo=timezone.utc)


# ---------------------------------------------------------------- helpers


def row(**overrides) -> dict:
    base = {"trace_id": "t-1", "ts": TS, "source": "synthetic", "feature": "chat", "model": "synth-medium",
            "prompt_tokens": 1000, "completion_tokens": 500, "latency_ms": 1200.0, "status": "ok",
            "error_type": None, "quality_score": 0.9}
    base.update(overrides)
    return base


def write_raw(data_dir: Path, name: str, rows: list[dict]) -> Path:
    path = data_dir / "raw" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=config.RAW_SCHEMA), path)
    return path


def plain(value):
    """NaN never equals NaN in Python, so compare it as text."""
    return "NaN" if isinstance(value, float) and math.isnan(value) else value


def layer(data_dir: Path, engine: str) -> dict[str, list[tuple]]:
    """The whole clean layer, sorted, without ingested_at (it is the run's clock time)."""
    con = clean_layer.connect_clean(data_dir, engine)
    try:
        sql = {"clean_traces": "SELECT * EXCLUDE (ingested_at) FROM clean_traces ORDER BY trace_id",
               "quarantine": "SELECT * EXCLUDE (ingested_at) FROM quarantine ORDER BY source_file, row_number",
               "ingest_manifest": "SELECT * EXCLUDE (ingested_at) FROM ingest_manifest ORDER BY source_file",
               "model_prices": "SELECT * FROM model_prices ORDER BY model"}
        return {t: [tuple(plain(v) for v in r) for r in con.execute(q).fetchall()] for t, q in sql.items()}
    finally:
        con.close()


def both_engines(tmp_path: Path, raw_files: dict[str, list[dict]]) -> tuple[Path, Path]:
    duck, spark_dir = tmp_path / "duck", tmp_path / "spark"
    for d in (duck, spark_dir):
        for name, rows in raw_files.items():
            write_raw(d, name, rows)
    ingest.ingest(duck, NOW)
    spark_ingest.ingest(spark_dir, NOW)
    return duck, spark_dir


def copy_raw(src: Path, dst: Path) -> Path:
    shutil.copytree(src / "raw", dst / "raw")
    shutil.copy(src / config.INCIDENTS_FILE_NAME, dst / config.INCIDENTS_FILE_NAME)
    return dst


@pytest.fixture(scope="module")
def generated(tmp_path_factory) -> Path:
    d = tmp_path_factory.mktemp("gen")
    generate.generate(generate.Settings(rows=60_000, days=10, end_date=date(2026, 11, 30), seed=42, data_dir=d))
    return d


# ---------------------------------------------------------------- same results as DuckDB


def test_spark_and_duckdb_give_the_same_layer_metrics_and_flags(spark, generated, tmp_path):
    duck = copy_raw(generated, tmp_path / "duck")
    spark_dir = copy_raw(generated, tmp_path / "spark")
    ingest.ingest(duck, NOW)
    spark_ingest.ingest(spark_dir, NOW)
    assert layer(spark_dir, "spark") == layer(duck, "duckdb")  # clean rows incl. cost, quarantine, manifest

    for d, engine in ((duck, "duckdb"), (spark_dir, "spark")):
        assert all(c.ok for c in run_checks(d, engine=engine)), engine
        transform(d, quiet=True, engine=engine)
        detect(d)
    con = ingest.connect(duck, read_only=True)
    con.execute(f"ATTACH '{ingest.db_path(spark_dir)}' AS s (READ_ONLY)")
    try:
        keys = "hour, model, calls, ok_calls"
        assert con.execute(f"SELECT {keys} FROM hourly_metrics ORDER BY 1, 2").fetchall() == \
            con.execute(f"SELECT {keys} FROM s.hourly_metrics ORDER BY 1, 2").fetchall()
        beyond = con.execute("""
            SELECT count(*) FROM hourly_metrics d JOIN s.hourly_metrics x USING (hour, model)
            WHERE abs(d.error_rate - x.error_rate) > 1e-9 OR abs(d.p95_latency_ms - x.p95_latency_ms) > 1e-9
               OR abs(d.avg_cost_usd - x.avg_cost_usd) > 1e-9 * greatest(1, abs(d.avg_cost_usd))
               OR abs(d.total_cost_usd - x.total_cost_usd) > 1e-9 * greatest(1, abs(d.total_cost_usd))
               OR abs(d.avg_quality - x.avg_quality) > 1e-9""").fetchone()[0]
        assert beyond == 0
        flags = "SELECT hour, model, anomaly_type, metric FROM {} ORDER BY ALL"
        assert con.execute(flags.format("anomalies")).fetchall() == con.execute(flags.format("s.anomalies")).fetchall()
    finally:
        con.close()
    assert score(spark_dir).detected == score(duck).detected


def test_every_rule_with_null_nan_and_infinity_matches_duckdb(spark, tmp_path):
    cases = [
        (row(trace_id=None), "missing_trace_id"),
        (row(trace_id=""), "missing_trace_id"),
        (row(trace_id="a", ts=None), "missing_ts"),
        (row(trace_id="b", ts=NOW + timedelta(days=1, microseconds=1)), "future_ts"),
        (row(trace_id="b2", ts=NOW + timedelta(days=1)), None),  # exactly 1 day ahead is allowed
        (row(trace_id="c", source=None), "invalid_source"),
        (row(trace_id="c2", source="Synthetic"), "invalid_source"),
        (row(trace_id="d", feature=None), "missing_feature"),
        (row(trace_id="d2", feature=""), "missing_feature"),
        (row(trace_id="d3", feature="brand_new"), None),
        (row(trace_id="e", model=None), "unknown_model"),
        (row(trace_id="e2", model="synth-unknown"), "unknown_model"),
        (row(trace_id="e3", source="ollama", model="llama3.2:1b"), None),  # local, unpriced, free
        (row(trace_id="e4", source="ollama", model=None), "unknown_model"),
        (row(trace_id="f", prompt_tokens=None), "invalid_tokens"),
        (row(trace_id="f2", completion_tokens=None), "invalid_tokens"),
        (row(trace_id="f3", prompt_tokens=-1), "invalid_tokens"),
        (row(trace_id="f4", completion_tokens=-1), "invalid_tokens"),
        (row(trace_id="f5", prompt_tokens=0, completion_tokens=0), None),
        (row(trace_id="g", latency_ms=None), "invalid_latency"),
        (row(trace_id="g2", latency_ms=math.nan), "invalid_latency"),
        (row(trace_id="g3", latency_ms=math.inf), "invalid_latency"),
        (row(trace_id="g4", latency_ms=-math.inf), "invalid_latency"),
        (row(trace_id="g5", latency_ms=0.0), "invalid_latency"),
        (row(trace_id="g6", latency_ms=-0.0), "invalid_latency"),
        (row(trace_id="g7", latency_ms=-5.0), "invalid_latency"),
        (row(trace_id="g8", latency_ms=1e-9), None),
        (row(trace_id="h", status=None), "invalid_status"),
        (row(trace_id="h2", status="cancelled"), "invalid_status"),
        (row(trace_id="i", quality_score=math.nan), "invalid_quality"),
        (row(trace_id="i2", quality_score=math.inf), "invalid_quality"),
        (row(trace_id="i3", quality_score=-math.inf), "invalid_quality"),
        (row(trace_id="i4", quality_score=-0.01), "invalid_quality"),
        (row(trace_id="i5", quality_score=1.01), "invalid_quality"),
        (row(trace_id="i6", quality_score=None), None),
        (row(trace_id="i7", quality_score=0.0), None),
        (row(trace_id="i8", quality_score=1.0), None),
        (row(trace_id="j", status="ok", error_type="timeout"), "inconsistent_error"),
        (row(trace_id="j2", status="error", error_type=None, quality_score=None), "inconsistent_error"),
        (row(trace_id="j3", status="error", error_type="timeout", quality_score=None, completion_tokens=7), None),
        # Several problems: the first rule in the order wins, in both engines.
        (row(trace_id="k", ts=None, model=None, latency_ms=math.nan, status=None), "missing_ts"),
        (row(trace_id="k2", latency_ms=math.inf, quality_score=math.nan), "invalid_latency"),
    ]
    duck, spark_dir = both_engines(tmp_path, {"dt=2026-11-01/part-x-1-main.parquet": [r for r, _ in cases]})
    duck_layer, spark_layer = layer(duck, "duckdb"), layer(spark_dir, "spark")
    assert spark_layer == duck_layer
    reasons = {r[13]: r[11] for r in spark_layer["quarantine"]}  # row_number -> reason
    assert [reasons.get(i) for i in range(len(cases))] == [expected for _, expected in cases]


def test_nan_regression_file_gives_the_same_quarantine_in_both_engines(spark, tmp_path):
    """The DuckDB statistics bug (DECISIONS 52): both engines must quarantine the same rows, same reasons."""
    from tests.test_ingest import nan_regression_rows

    duck, spark_dir = both_engines(tmp_path, {"dt=2026-11-01/part-a-1-main.parquet": nan_regression_rows()})
    assert layer(spark_dir, "spark") == layer(duck, "duckdb")
    assert [(r[0], r[11]) for r in layer(spark_dir, "spark")["quarantine"]] == [
        ("nan-latency", "invalid_latency"), ("nan-quality", "invalid_quality")]


def test_first_copy_by_file_path_then_row_position_and_later_batches(spark, tmp_path):
    files = {
        "dt=2026-11-02/part-b-1-main.parquet": [row(trace_id="x", latency_ms=2.0), row(trace_id="y")],
        "dt=2026-11-01/part-a-1-main.parquet": [
            row(trace_id="z"), row(trace_id="y", latency_ms=3.0), row(trace_id="y", latency_ms=4.0),
            row(trace_id="x", latency_ms=1.0), row(trace_id="x", latency_ms=math.nan)],  # bad copy: quarantined
    }
    duck, spark_dir = both_engines(tmp_path, files)
    assert layer(spark_dir, "spark") == layer(duck, "duckdb")
    clean = {r[0]: (r[7], r[12]) for r in layer(spark_dir, "spark")["clean_traces"]}  # latency, source_file
    assert clean["x"] == (1.0, "dt=2026-11-01/part-a-1-main.parquet")  # earlier path wins
    assert clean["y"] == (3.0, "dt=2026-11-01/part-a-1-main.parquet")  # then the earlier row
    manifest = {r[0]: r[2:] for r in layer(spark_dir, "spark")["ingest_manifest"]}
    assert manifest["dt=2026-11-01/part-a-1-main.parquet"] == (5, 3, 1, 1)
    assert manifest["dt=2026-11-02/part-b-1-main.parquet"] == (2, 0, 0, 2)

    # A later batch: a trace_id that is already loaded is a duplicate.
    for d in (duck, spark_dir):
        write_raw(d, "dt=2026-11-03/part-c-1-main.parquet", [row(trace_id="x"), row(trace_id="new")])
    ingest.ingest(duck, NOW)
    spark_ingest.ingest(spark_dir, NOW)
    assert layer(spark_dir, "spark") == layer(duck, "duckdb")
    assert spark_ingest.duplicate_keys(spark, spark_catalog(spark_dir)) == {
        "clean_traces.trace_id": 0, "quarantine.(source_file, row_number)": 0, "ingest_manifest.source_file": 0}


def spark_catalog(data_dir: Path) -> str:
    from llmlens.spark.session import catalog_for
    return catalog_for(clean_layer.warehouse_dir(data_dir))


def test_second_run_loads_nothing_and_changes_nothing(spark, generated, tmp_path):
    d = copy_raw(generated, tmp_path / "s")
    spark_ingest.ingest(d, NOW)
    before = layer(d, "spark")
    assert spark_ingest.ingest(d, NOW) == []
    assert layer(d, "spark") == before


def test_changed_raw_file_fails_loudly_and_bad_schema_writes_nothing(spark, tmp_path):
    path = write_raw(tmp_path, "dt=2026-11-01/part-a-1-main.parquet", [row(trace_id="a")])
    spark_ingest.ingest(tmp_path, NOW)
    write_raw(tmp_path, "dt=2026-11-01/part-a-1-main.parquet", [row(trace_id="changed")])
    with pytest.raises(IngestError, match="changed after it was loaded"):
        spark_ingest.ingest(tmp_path, NOW)

    other = tmp_path / "other"
    write_raw(other, "dt=2026-11-01/part-a-1-main.parquet", [row(trace_id="a")])
    bad = other / "raw" / "dt=2026-11-02" / "part-b-1-main.parquet"
    bad.parent.mkdir(parents=True)
    pq.write_table(pa.table({"trace_id": ["b"]}), bad)
    with pytest.raises(IngestError, match="wrong schema"):
        spark_ingest.ingest(other, NOW)
    # The batch is checked before any write: nothing is loaded, not even the good file.
    assert layer(other, "spark")["clean_traces"] == []


# ---------------------------------------------------------------- crash between table writes


CRASH_SCRIPT = """
import os, sys
from datetime import datetime, timezone
from pathlib import Path
from llmlens.spark import ingest as si
from llmlens.spark.session import get_spark
get_spark(shuffle_partitions=4, driver_memory="2g")
def crash(table):
    if table == sys.argv[2]:
        os._exit(9)   # no cleanup, like kill -9
si.write_step = crash
si.ingest(Path(sys.argv[1]), datetime(2026, 12, 1, tzinfo=timezone.utc))
"""


@pytest.fixture(scope="module")
def small(tmp_path_factory) -> tuple[Path, dict]:
    """5,000 generated rows and the Spark layer of an uninterrupted run."""
    d = tmp_path_factory.mktemp("small")
    generate.generate(generate.Settings(rows=5_000, days=10, end_date=date(2026, 11, 30), seed=3, data_dir=d))
    reference = copy_raw(d, d / "reference")
    spark_ingest.ingest(reference, NOW)
    return d, layer(reference, "spark")


@pytest.mark.parametrize("crash_after", ["model_prices", "clean_traces", "quarantine", "ingest_manifest"])
def test_crash_between_table_writes_then_rerun_matches_a_clean_run(spark, small, tmp_path, crash_after):
    generated_small, reference = small
    d = copy_raw(generated_small, tmp_path / "d")
    result = subprocess.run([sys.executable, "-c", CRASH_SCRIPT, str(d), crash_after], cwd=config.PROJECT_ROOT)
    assert result.returncode == 9
    after_crash = layer(d, "spark")
    expected_manifest = reference["ingest_manifest"] if crash_after == "ingest_manifest" else []
    assert after_crash["ingest_manifest"] == expected_manifest  # manifest is written last
    if crash_after in ("clean_traces", "quarantine"):
        assert after_crash["clean_traces"] == reference["clean_traces"]  # already merged before the crash

    spark_ingest.ingest(d, datetime(2026, 12, 2, tzinfo=timezone.utc))  # the rerun
    assert layer(d, "spark") == reference  # same rows, same manifest counts, no duplicates or gaps
    assert not any(spark_ingest.duplicate_keys(spark, spark_catalog(d)).values())


# ---------------------------------------------------------------- the rest of the pipeline


def test_dbt_reads_one_fixed_snapshot(spark, tmp_path):
    write_raw(tmp_path, "dt=2026-11-01/part-a-1-main.parquet", [row(trace_id=f"a{i}") for i in range(30)])
    spark_ingest.ingest(tmp_path, NOW)
    con = clean_layer.duckdb_connect()
    clean_layer.load_iceberg(con)
    first = clean_layer.snapshot_ids(con, tmp_path)
    con.close()
    write_raw(tmp_path, "dt=2026-11-02/part-b-1-main.parquet", [row(trace_id=f"b{i}") for i in range(20)])
    spark_ingest.ingest(tmp_path, NOW)  # a newer snapshot now exists

    def calls() -> int:
        con = ingest.connect(tmp_path, read_only=True)
        try:
            return con.execute("SELECT count(*) FROM fct_llm_calls").fetchone()[0]
        finally:
            con.close()

    transform(tmp_path, quiet=True, engine="spark", snapshots=first)
    assert calls() == 30  # every model and test read the older snapshot
    transform(tmp_path, quiet=True, engine="spark")
    assert calls() == 50  # by default: the newest snapshot when transform starts


def test_check_and_dashboard_read_quarantine_and_manifest_from_iceberg(spark, generated, tmp_path, monkeypatch):
    root = tmp_path / "root"
    d = copy_raw(generated, root / "dev")
    spark_ingest.ingest(d, NOW)
    checks = run_checks(d, engine="spark", expect_clean=59_700, expect_quarantined=300,
                        expect_duplicates=600, expect_each_reason=30)
    assert all(c.ok for c in checks), [c for c in checks if not c.ok]
    transform(d, quiet=True, engine="spark")
    detect(d)
    assert clean_layer.engine_of(d) == "spark"
    quality = dd.data_quality(d)
    assert (quality["raw"], quality["clean"], quality["quarantined"], quality["duplicates"]) == \
        (60_600, 59_700, 300, 600)
    monkeypatch.setenv("LLMLENS_DATA_ROOT", str(root))
    at = AppTest.from_file(str(config.PROJECT_ROOT / "dashboard.py"), default_timeout=60).run()
    assert not at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Quarantined rows"] == "300" and metrics["Raw rows loaded"] == "60,600"
    assert any("Iceberg tables (Spark)" in c.value for c in at.sidebar.caption)


# ---------------------------------------------------------------- session settings


def lan_address() -> str | None:
    """This Mac's address on the local network (no packet is sent)."""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("10.255.255.255", 1))
        ip = s.getsockname()[0]
    except OSError:
        return None
    finally:
        s.close()
    return None if ip.startswith("127.") else ip


def can_connect(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=2):
            return True
    except OSError:
        return False


def test_spark_and_its_web_ui_listen_on_localhost_only(spark):
    ui_port = int(spark.sparkContext.uiWebUrl.rsplit(":", 1)[1])
    driver_port = int(spark.conf.get("spark.driver.port"))
    block_port = spark.sparkContext._jsc.sc().env().blockManager().blockManagerId().port()
    assert urllib.request.urlopen(f"http://127.0.0.1:{ui_port}/", timeout=5).status == 200
    lan = lan_address()
    if lan is None:
        pytest.skip("No local network address on this machine")
    for port in (ui_port, driver_port, block_port):
        assert can_connect("127.0.0.1", port), port
        assert not can_connect(lan, port), f"port {port} is reachable from the network address {lan}"


def test_spark_runs_in_utc(spark, tmp_path):
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    assert spark.sparkContext._jvm.java.lang.System.getProperty("user.timezone") == "UTC"
    late = datetime(2026, 11, 1, 23, 30, tzinfo=timezone.utc)  # 05:00 the next day in +05:30
    write_raw(tmp_path, "dt=2026-11-01/part-a-1-main.parquet", [row(trace_id="late", ts=late)])
    spark_ingest.ingest(tmp_path, NOW)
    parts = spark.sql(f"SELECT partition.ts_day FROM {spark_catalog(tmp_path)}.llmlens.clean_traces.partitions") \
        .collect()
    assert [str(p.ts_day) for p in parts] == ["2026-11-01"]
    assert layer(tmp_path, "spark")["clean_traces"][0][1] == late


def test_schema_evolution_and_time_travel(spark, tmp_path):
    write_raw(tmp_path, "dt=2026-11-01/part-a-1-main.parquet", [row(trace_id=f"a{i}") for i in range(5)])
    spark_ingest.ingest(tmp_path, NOW)
    table = f"{spark_catalog(tmp_path)}.llmlens.clean_traces"
    first = spark.sql(f"SELECT snapshot_id FROM {table}.snapshots").first().snapshot_id
    spark.sql(f"ALTER TABLE {table} ADD COLUMN region STRING")  # schema evolution
    write_raw(tmp_path, "dt=2026-11-02/part-b-1-main.parquet", [row(trace_id=f"b{i}") for i in range(3)])
    spark_ingest.ingest(tmp_path, NOW)  # still works: the merge names its columns, region stays NULL
    assert spark.sql(f"SELECT count(*) c FROM {table} WHERE region IS NULL").first().c == 8
    assert spark.sql(f"SELECT count(*) c FROM {table} VERSION AS OF {first}").first().c == 5  # time travel
    con = clean_layer.duckdb_connect()
    clean_layer.load_iceberg(con)
    path = str(clean_layer.table_dir(tmp_path, "clean_traces"))
    assert con.execute(f"SELECT count(*) FROM iceberg_scan(?, snapshot_from_id = {first})", [path]).fetchone()[0] == 5
    con.close()
    assert all(c.ok for c in run_checks(tmp_path, engine="spark"))
