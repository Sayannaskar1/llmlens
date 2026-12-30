"""Phase 1 tests: the generator writes the data we think it writes.

Small data (5,000 base rows) in temporary folders. Never data/dev.
"""

import json
import subprocess
import sys
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from llmlens import config, generate
from llmlens.generate import GeneratorError, Settings
from llmlens.summary import read_raw

ROWS = 5_000
DAYS = 30
END = date(2026, 11, 30)
INGESTION_TIME = datetime(2026, 12, 1, tzinfo=timezone.utc)  # fixed, so tests never depend on today


def settings(data_dir: Path, seed: int = 42, rows: int = ROWS, days: int = DAYS) -> Settings:
    return Settings(rows=rows, days=days, end_date=END, seed=seed, data_dir=data_dir)


def all_files(data_dir: Path) -> dict[str, pa.Table]:
    raw = data_dir / "raw"
    return {str(p.relative_to(raw)): pq.read_table(p) for p in sorted(raw.glob("dt=*/*.parquet"))}


@pytest.fixture(scope="module")
def small(tmp_path_factory) -> Path:
    data_dir = tmp_path_factory.mktemp("small")
    generate.generate(settings(data_dir))
    return data_dir


def first_failed_rule(row: dict, prices: dict) -> str | None:
    """Independent copy of DATA_SPEC section 4, used to check the bad rows."""
    if row["trace_id"] in (None, ""):
        return "missing_trace_id"
    if row["ts"] is None:
        return "missing_ts"
    if row["ts"] > INGESTION_TIME + timedelta(days=1):
        return "future_ts"
    if row["source"] not in config.SOURCES:
        return "invalid_source"
    if row["feature"] in (None, ""):
        return "missing_feature"
    if row["model"] is None or (row["source"] == "synthetic" and row["model"] not in prices):
        return "unknown_model"
    if row["prompt_tokens"] is None or row["completion_tokens"] is None \
            or row["prompt_tokens"] < 0 or row["completion_tokens"] < 0:
        return "invalid_tokens"
    if row["latency_ms"] is None or row["latency_ms"] <= 0:
        return "invalid_latency"
    if row["status"] not in config.STATUSES:
        return "invalid_status"
    if row["quality_score"] is not None and not 0 <= row["quality_score"] <= 1:
        return "invalid_quality"
    return None


# ---------------------------------------------------------------- reproducible


def test_same_seed_gives_same_rows(small, tmp_path):
    generate.generate(settings(tmp_path))
    first, second = all_files(small), all_files(tmp_path)
    assert first.keys() == second.keys()
    for name in first:
        assert first[name].equals(second[name]), name
    assert (small / "injected_incidents.json").read_text() == (tmp_path / "injected_incidents.json").read_text()


def test_different_seed_gives_different_rows(small, tmp_path):
    generate.generate(settings(tmp_path, seed=7))
    a = read_raw(small).drop_columns(["trace_id", "source_file"])
    b = read_raw(tmp_path).drop_columns(["trace_id", "source_file"])
    assert not a.equals(b)


# ---------------------------------------------------------------- layout and schema


def test_one_folder_per_day_with_numbered_files(small):
    folders = sorted(p.name for p in (small / "raw").iterdir())
    assert folders == [f"dt={END - timedelta(days=d):%Y-%m-%d}" for d in reversed(range(DAYS))]
    batch = settings(small).batch_id
    for folder in (small / "raw").iterdir():
        names = sorted(p.name for p in folder.iterdir())
        assert names[0] == f"part-{batch}-1-main.parquet"
        assert names[1:] in ([], [f"part-{batch}-2-late.parquet"])
    assert not (small / "_tmp").exists()


def test_files_match_raw_schema(small):
    for name, table in all_files(small).items():
        assert table.schema.equals(config.RAW_SCHEMA), name


def test_valid_timestamps_are_in_their_date_folder(small):
    table = read_raw(small)
    for row in table.select(["ts", "source_file"]).to_pylist():
        if row["ts"] is not None and row["ts"].year != config.FUTURE_YEAR:
            assert row["source_file"].startswith(f"dt={row['ts']:%Y-%m-%d}/")


# ---------------------------------------------------------------- problems added on purpose


def test_row_counts(small):
    table = read_raw(small)
    n_dup = int(ROWS * config.DUPLICATE_RATE + 0.5)
    assert len(table) == ROWS + n_dup
    assert int(pc.sum(table.column("late")).as_py()) == n_dup - n_dup // 2


def test_duplicates_are_exact_copies_in_the_expected_places(small):
    table = read_raw(small)
    rows = table.to_pylist()
    by_id: dict[str, list[dict]] = {}
    for row in rows:
        by_id.setdefault(row["trace_id"], []).append(row)
    copies = {tid: group for tid, group in by_id.items() if tid not in (None, "") and len(group) > 1}

    n_dup = int(ROWS * config.DUPLICATE_RATE + 0.5)
    assert len(copies) == n_dup  # every duplicated row is copied exactly once
    same_file = late_file = 0
    for group in copies.values():
        assert len(group) == 2
        a, b = group
        strip = lambda r: {k: v for k, v in r.items() if k not in ("source_file", "late")}
        assert strip(a) == strip(b)  # exact copy
        assert a["source_file"].split("/")[0] == b["source_file"].split("/")[0]  # same date folder
        if a["late"] or b["late"]:
            late_file += 1
        else:
            same_file += 1
    assert same_file == n_dup // 2
    assert late_file == n_dup - n_dup // 2

    # Late files hold only duplicates.
    late_ids = {r["trace_id"] for r in rows if r["late"]}
    assert late_ids <= set(copies)


def test_every_bad_row_reason_in_expected_amount(small):
    prices = config.load_prices()
    rows = read_raw(small).to_pylist()
    reasons = Counter(first_failed_rule(r, prices) for r in rows)
    n_bad = int(ROWS * config.BAD_ROW_RATE + 0.5)
    expected = generate.split_evenly(n_bad, len(config.BAD_ROW_REASONS))
    for reason, count in zip(config.BAD_ROW_REASONS, expected):
        assert reasons[reason] == count, reason
    assert sum(v for k, v in reasons.items() if k is not None) == n_bad

    # Bad rows are never duplicated.
    bad_ids = [r["trace_id"] for r in rows if first_failed_rule(r, prices) not in (None, "missing_trace_id")]
    assert len(bad_ids) == len(set(bad_ids))

    # Future timestamps are far ahead, not just slightly late.
    future = [r["ts"] for r in rows if first_failed_rule(r, prices) == "future_ts"]
    assert all(ts.year == config.FUTURE_YEAR for ts in future)


def test_valid_rows_are_consistent(small):
    """Valid rows never mix ok with an error type, or error with tokens or a quality score."""
    prices = config.load_prices()
    for r in read_raw(small).to_pylist():
        if first_failed_rule(r, prices) is not None:
            continue
        assert r["feature"] in config.FEATURES
        if r["status"] == "ok":
            assert r["error_type"] is None
            assert r["completion_tokens"] > 0
        else:
            assert r["error_type"] in config.ERROR_TYPES
            assert r["completion_tokens"] == 0
            assert r["quality_score"] is None


# ---------------------------------------------------------------- incidents


def test_incident_file_follows_the_rules(small):
    incidents = json.loads((small / "injected_incidents.json").read_text())
    assert len(incidents) == 8
    assert Counter(i["type"] for i in incidents) == {t: 2 for t in config.INCIDENT_TYPES}
    assert [i["incident_id"] for i in incidents] == list(range(1, 9))

    first_allowed = datetime(2026, 11, 1 + config.INCIDENT_EARLIEST_DAY)
    data_end = datetime(2026, 12, 1)
    parse = lambda s: datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ")
    for inc in incidents:
        start, end = parse(inc["start_hour"]), parse(inc["end_hour"])
        assert config.INCIDENT_MIN_HOURS <= (end - start) / timedelta(hours=1) <= config.INCIDENT_MAX_HOURS
        assert start >= first_allowed and end <= data_end
        assert inc["model"] in config.MODEL_PROFILES
        assert ("error_type" in inc) == (inc["type"] == "error_spike")

    for a in incidents:
        for b in incidents:
            if a is not b and a["model"] == b["model"]:
                gap = timedelta(hours=config.INCIDENT_MIN_GAP_HOURS)
                assert parse(a["end_hour"]) + gap <= parse(b["start_hour"]) or \
                       parse(b["end_hour"]) + gap <= parse(a["start_hour"])


def test_incidents_are_visible_in_the_data(tmp_path):
    """With enough rows per hour, each incident clearly changes its metric."""
    generate.generate(settings(tmp_path, rows=60_000, days=10))
    table = read_raw(tmp_path)
    incidents = json.loads((tmp_path / "injected_incidents.json").read_text())
    col = {n: table.column(n).to_numpy(zero_copy_only=False) for n in
           ("model", "status", "latency_ms", "completion_tokens", "quality_score", "error_type")}
    ts = pc.cast(table.column("ts"), pa.int64()).to_numpy(zero_copy_only=False)
    ok, err = col["status"] == "ok", col["status"] == "error"

    for inc in incidents:
        to_us = lambda s: datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp() * 1e6
        m = col["model"] == inc["model"]
        inside = m & (ts >= to_us(inc["start_hour"])) & (ts < to_us(inc["end_hour"]))
        outside = m & ~inside
        if inc["type"] == "latency_spike":
            ratio = np.nanmedian(col["latency_ms"][inside & ok]) / np.nanmedian(col["latency_ms"][outside & ok])
            assert 3 < ratio < 5
        elif inc["type"] == "cost_spike":
            ratio = np.nanmean(col["completion_tokens"][inside & ok]) / np.nanmean(col["completion_tokens"][outside & ok])
            assert 3.5 < ratio < 6.5
        elif inc["type"] == "error_spike":
            rate = (inside & err).sum() / (inside & (ok | err)).sum()
            assert 0.2 < rate < 0.4
            assert set(col["error_type"][inside & err]) == {inc["error_type"]}
        else:
            drop = np.nanmean(col["quality_score"][outside & ok].astype(float)) - \
                   np.nanmean(col["quality_score"][inside & ok].astype(float))
            assert 0.15 < drop < 0.35


# ---------------------------------------------------------------- safety


def test_second_run_into_same_folder_stops(small):
    before = all_files(small)
    with pytest.raises(GeneratorError, match="already holds raw data"):
        generate.generate(settings(small))
    after = all_files(small)
    assert before.keys() == after.keys()
    assert all(before[k].equals(after[k]) for k in before)


def test_interrupted_run_leaves_no_raw_folder_and_rerun_matches(small, tmp_path, monkeypatch):
    real_write_day = generate._write_day
    calls = {"n": 0}

    def crash_on_fourth_day(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 4:
            raise KeyboardInterrupt("simulated interruption")
        real_write_day(*args, **kwargs)

    monkeypatch.setattr(generate, "_write_day", crash_on_fourth_day)
    with pytest.raises(KeyboardInterrupt):
        generate.generate(settings(tmp_path))

    # Nothing is in place: no raw folder, no incident file, only leftovers in _tmp.
    assert not (tmp_path / "raw").exists()
    assert not (tmp_path / "injected_incidents.json").exists()
    assert any((tmp_path / "_tmp" / "raw").iterdir())
    (tmp_path / "_tmp" / "junk.txt").write_text("leftover")

    monkeypatch.setattr(generate, "_write_day", real_write_day)
    generate.generate(settings(tmp_path))

    assert not (tmp_path / "_tmp").exists()
    clean, rerun = all_files(small), all_files(tmp_path)
    assert clean.keys() == rerun.keys()
    assert all(clean[k].equals(rerun[k]) for k in clean)
    assert (small / "injected_incidents.json").read_text() == (tmp_path / "injected_incidents.json").read_text()


def test_command_line(tmp_path):
    cmd = [sys.executable, "-m", "llmlens", "generate", "--rows", "2000", "--data-dir", str(tmp_path / "d")]
    first = subprocess.run(cmd, capture_output=True, text=True, cwd=config.PROJECT_ROOT)
    assert first.returncode == 0, first.stderr
    assert (tmp_path / "d" / "injected_incidents.json").exists()

    second = subprocess.run(cmd, capture_output=True, text=True, cwd=config.PROJECT_ROOT)
    assert second.returncode == 1
    assert "already holds raw data" in second.stderr


# ---------------------------------------------------------------- incident strength (phase 3)

# SHA-256 of the 5,000-row seed 42 dataset (file paths + bytes + answer file).
# File bytes include the Parquet writer's version, so the fingerprint belongs to one pyarrow version:
#   pyarrow 27.0.0 (phases 1-3): 3df287ed33792e505dcf7a290c329b39ed7d1a71cdde842b7398b299b2c005e2
#   pyarrow 26.0.1 (phase 4, forced by streamlit): the value below.
# On 2026-12-29 the two outputs were compared file by file: all 48 tables value-identical, answer file
# byte-identical; only the "created_by" stamp differed. The value check below runs on every platform.
FINGERPRINTS = {"26.0.1": "a81f9acacbd1ea0982479605e9e99a717ca626fe48b9a4aa8bee651e55ad8680",
                "27.0.0": "3df287ed33792e505dcf7a290c329b39ed7d1a71cdde842b7398b299b2c005e2"}
FIXTURES = Path(__file__).parent / "fixtures"


def fingerprint(data_dir: Path) -> str:
    import hashlib
    h = hashlib.sha256()
    for p in sorted((data_dir / "raw").glob("dt=*/*.parquet")) + [data_dir / "injected_incidents.json"]:
        h.update(p.relative_to(data_dir).as_posix().encode())
        h.update(p.read_bytes())
    return h.hexdigest()


@pytest.mark.skipif(sys.platform != "darwin", reason="exact bytes are only promised on the macOS dev machine")
def test_default_strength_gives_exactly_the_phase1_bytes_on_macos(small):
    assert pa.__version__ in FINGERPRINTS, f"no fingerprint recorded for pyarrow {pa.__version__}"
    assert fingerprint(small) == FINGERPRINTS[pa.__version__]


def test_default_strength_gives_the_phase1_values_on_every_platform(small):
    """Compared with a copy of the phase 1 output (tests/fixtures, written by pyarrow 27 on macOS).

    Counts, IDs, text, timestamps and whole numbers must match exactly. Decimals may differ in the
    last digits, because maths functions such as exp() can round differently on another OS:
    latency is rounded to 0.1 ms and quality to 0.001, so allow one rounding step.
    """
    expected = pq.read_table(FIXTURES / "reference_s42_r5000.parquet")
    actual = read_raw(small)
    assert actual.num_rows == expected.num_rows
    assert actual.column_names == expected.column_names
    exact = ["source_file", "late", "trace_id", "ts", "source", "feature", "model", "prompt_tokens",
             "completion_tokens", "status", "error_type"]
    for name in exact:
        assert actual.column(name).to_pylist() == expected.column(name).to_pylist(), name
    for name, tolerance in (("latency_ms", 0.1 + 1e-9), ("quality_score", 0.001 + 1e-9)):
        a = np.array(actual.column(name).to_pylist(), dtype=float)
        e = np.array(expected.column(name).to_pylist(), dtype=float)
        assert np.array_equal(np.isnan(a), np.isnan(e)), f"{name}: nulls differ"
        assert np.nanmax(np.abs(a - e)) <= tolerance, name
    assert json.loads((small / "injected_incidents.json").read_text()) == \
        json.loads((FIXTURES / "reference_s42_r5000_incidents.json").read_text())


def in_incident_mask(table: pa.Table, incidents: list[dict]) -> np.ndarray:
    model = table.column("model").to_numpy(zero_copy_only=False)
    ts = pc.cast(table.column("ts"), pa.int64()).to_numpy(zero_copy_only=False)
    mask = np.zeros(len(table), dtype=bool)
    for inc in incidents:
        to_us = lambda s: datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp() * 1e6
        mask |= (model == inc["model"]) & (ts >= to_us(inc["start_hour"])) & (ts < to_us(inc["end_hour"]))
    return mask


def changed_rows(a: pa.Table, b: pa.Table) -> np.ndarray:
    a = a.drop_columns(["trace_id", "source_file"])
    b = b.drop_columns(["trace_id", "source_file"])
    changed = np.zeros(len(a), dtype=bool)
    for name in a.column_names:
        x, y = a.column(name).to_pylist(), b.column(name).to_pylist()
        changed |= np.array([p != q for p, q in zip(x, y)])
    return changed


@pytest.mark.parametrize("strength", [0.5, 0.0])
def test_weaker_strength_changes_only_incident_rows(small, tmp_path, strength):
    generate.generate(Settings(rows=ROWS, days=DAYS, end_date=END, seed=42, data_dir=tmp_path,
                               incident_strength=strength))
    full, weak = read_raw(small), read_raw(tmp_path)
    assert len(full) == len(weak)
    incidents = json.loads((small / "injected_incidents.json").read_text())
    inside = in_incident_mask(full, incidents)
    changed = changed_rows(full, weak)
    assert not (changed & ~inside).any()  # nothing outside an incident changes
    assert changed.any()  # and the incidents really are weaker

    answer = json.loads((tmp_path / "injected_incidents.json").read_text())
    if strength == 0.0:
        assert answer == []  # no real incidents
    else:
        assert [{k: v for k, v in a.items() if k != "strength"} for a in answer] == incidents
        assert all(a["strength"] == strength for a in answer)
    assert all(p.name.endswith(f"-x{strength:g}-1-main.parquet") or p.name.endswith(f"-x{strength:g}-2-late.parquet")
               for p in (tmp_path / "raw").glob("dt=*/*.parquet"))


def test_strength_must_be_between_0_and_1(tmp_path):
    with pytest.raises(GeneratorError, match="between 0 and 1"):
        generate.generate(Settings(rows=ROWS, days=DAYS, end_date=END, seed=42, data_dir=tmp_path,
                                   incident_strength=1.5))
