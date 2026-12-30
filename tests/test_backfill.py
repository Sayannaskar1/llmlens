"""Phase 7: backfill rebuilds chosen dt= folders from raw in one transaction."""

import subprocess
import sys
from datetime import date, timedelta
from pathlib import Path

import pytest

from llmlens import ingest
from llmlens.check import run_checks
from llmlens.ingest import IngestError
from test_ingest import NOW, TS, copy_raw, generated_raw, query, row, snapshot, write_raw  # noqa: F401

PROJECT = Path(__file__).resolve().parent.parent
D10, D12 = date(2026, 11, 10), date(2026, 11, 12)


def execute(data_dir: Path, *sql: str) -> None:
    con = ingest.connect(data_dir)
    try:
        for statement in sql:
            con.execute(statement)
    finally:
        con.close()


def damage(data_dir: Path) -> None:
    """Break dt=2026-11-10..12 in every table, the way a bad manual fix or a bug would."""
    rng = "split_part(source_file, '/', 1) BETWEEN 'dt=2026-11-10' AND 'dt=2026-11-12'"
    execute(data_dir,
            f"DELETE FROM clean_traces WHERE {rng} AND hash(trace_id) % 3 = 0",
            f"UPDATE quarantine SET reason = 'invalid_tokens' WHERE {rng}",
            f"UPDATE ingest_manifest SET rows_clean = rows_clean + 7 WHERE {rng}",
            f"DELETE FROM ingest_manifest WHERE source_file = (SELECT min(source_file) FROM ingest_manifest WHERE {rng})",
            "INSERT INTO clean_traces SELECT * REPLACE ('stray-' || trace_id AS trace_id, "
            "'dt=2026-11-11/part-fake.parquet' AS source_file) "
            "FROM clean_traces WHERE source_file LIKE 'dt=2026-11-11/%' LIMIT 5")  # rows no raw file holds


def test_backfill_repairs_damaged_dates_and_matches_a_clean_run(generated_raw, tmp_path):
    copy_raw(generated_raw, tmp_path)
    ingest.ingest(tmp_path, NOW)
    reference = snapshot(tmp_path)
    damage(tmp_path)
    assert snapshot(tmp_path) != reference
    results = ingest.backfill(tmp_path, D10, D12, NOW)
    assert {r.source_file.split("/")[0] for r in results} == {"dt=2026-11-10", "dt=2026-11-11", "dt=2026-11-12"}
    assert snapshot(tmp_path) == reference
    assert all(c.ok for c in run_checks(tmp_path))


def test_backfill_of_an_undamaged_range_changes_nothing(generated_raw, tmp_path):
    copy_raw(generated_raw, tmp_path)
    ingest.ingest(tmp_path, NOW)
    reference = snapshot(tmp_path)
    ingest.backfill(tmp_path, D10, D12, NOW)
    ingest.backfill(tmp_path, date(2026, 11, 1), date(2026, 11, 30), NOW)  # the whole month
    assert snapshot(tmp_path) == reference


def test_range_is_chosen_by_folder_not_by_ts(tmp_path):
    # This file sits in dt=2026-11-05 but its rows are from 2026-11-03 (late arrival).
    write_raw(tmp_path, "dt=2026-11-05/part-a.parquet", [row(trace_id="late", ts=TS + timedelta(days=2))])
    write_raw(tmp_path, "dt=2026-11-03/part-a.parquet", [row(trace_id="on-time", ts=TS + timedelta(days=2))])
    ingest.ingest(tmp_path, NOW)
    results = ingest.backfill(tmp_path, date(2026, 11, 5), date(2026, 11, 5), NOW)
    assert [r.source_file for r in results] == ["dt=2026-11-05/part-a.parquet"]


def test_duplicates_across_the_range_boundary_match_a_clean_run(tmp_path):
    before = [row(trace_id="x"), row(trace_id="b-only")]
    inside = [row(trace_id="x"), row(trace_id="y"), row(trace_id="in-only")]
    after = [row(trace_id="y"), row(trace_id="a-only")]
    write_raw(tmp_path, "dt=2026-11-01/part-a.parquet", before)
    write_raw(tmp_path, "dt=2026-11-02/part-a.parquet", inside)
    write_raw(tmp_path, "dt=2026-11-03/part-a.parquet", after)
    ingest.ingest(tmp_path, NOW)
    reference = snapshot(tmp_path)
    execute(tmp_path, "DELETE FROM clean_traces WHERE source_file LIKE 'dt=2026-11-02/%'")
    ingest.backfill(tmp_path, date(2026, 11, 2), date(2026, 11, 2), NOW)
    assert snapshot(tmp_path) == reference
    kept = dict(query(tmp_path, "SELECT trace_id, source_file FROM clean_traces"))
    assert kept["x"].startswith("dt=2026-11-01")  # the earlier file outside the range keeps it
    assert kept["y"].startswith("dt=2026-11-02")  # the range keeps it; the later file still counts a duplicate


def test_backfill_rejects_a_range_whose_copies_are_kept_in_a_later_file(tmp_path):
    # Files arrived out of path order: dt=2026-11-03 was loaded first and kept trace "z".
    write_raw(tmp_path, "dt=2026-11-03/part-a.parquet", [row(trace_id="z")])
    ingest.ingest(tmp_path, NOW)
    write_raw(tmp_path, "dt=2026-11-02/part-a.parquet", [row(trace_id="z"), row(trace_id="w")])
    ingest.ingest(tmp_path, NOW)
    before = snapshot(tmp_path)
    with pytest.raises(IngestError, match=r"nothing changed.*dt=2026-11-03/part-a.parquet.*--end-date 2026-11-03"):
        ingest.backfill(tmp_path, date(2026, 11, 2), date(2026, 11, 2), NOW)
    assert snapshot(tmp_path) == before
    ingest.backfill(tmp_path, date(2026, 11, 2), date(2026, 11, 3), NOW)  # the suggested wider range works
    assert dict(query(tmp_path, "SELECT trace_id, source_file FROM clean_traces"))["z"].startswith("dt=2026-11-02")


CRASH = """
import os, sys
from datetime import date, datetime, timezone
from pathlib import Path
from llmlens import ingest
ingest._before_backfill_commit = lambda: os._exit(9)
ingest.backfill(Path(sys.argv[1]), date(2026, 11, 10), date(2026, 11, 12), datetime(2026, 12, 1, tzinfo=timezone.utc))
"""


def test_crash_before_the_backfill_commit_changes_nothing(generated_raw, tmp_path):
    copy_raw(generated_raw, tmp_path)
    ingest.ingest(tmp_path, NOW)
    reference = snapshot(tmp_path)
    damage(tmp_path)
    damaged = snapshot(tmp_path)
    done = subprocess.run([sys.executable, "-c", CRASH, str(tmp_path)], cwd=PROJECT)
    assert done.returncode == 9
    assert snapshot(tmp_path) == damaged  # one transaction: all or nothing
    ingest.backfill(tmp_path, D10, D12, NOW)
    assert snapshot(tmp_path) == reference


def test_backfill_errors(generated_raw, tmp_path):
    copy_raw(generated_raw, tmp_path)
    ingest.ingest(tmp_path, NOW)
    with pytest.raises(IngestError, match="after"):
        ingest.backfill(tmp_path, D12, D10, NOW)
    with pytest.raises(IngestError, match="No raw files"):
        ingest.backfill(tmp_path, date(2025, 1, 1), date(2025, 1, 2), NOW)
    execute(tmp_path, "INSERT INTO ingest_manifest SELECT * REPLACE ('dt=2026-11-10/part-gone.parquet' AS source_file) "
                      "FROM ingest_manifest LIMIT 1")
    with pytest.raises(IngestError, match="missing from raw"):
        ingest.backfill(tmp_path, D10, D12, NOW)


@pytest.mark.parametrize("extra, message", [
    (["--start-date", "2026-11-10"], "both --start-date and --end-date"),
    (["--start-date", "2026-11-10", "--end-date", "2026-11-12", "--engine", "spark"], "DuckDB engine only"),
])
def test_command_line_backfill_options(tmp_path, extra, message):
    done = subprocess.run([sys.executable, "-m", "llmlens", "ingest", "--data-dir", str(tmp_path), *extra],
                          cwd=PROJECT, capture_output=True, text=True)
    assert done.returncode != 0 and message in done.stderr
