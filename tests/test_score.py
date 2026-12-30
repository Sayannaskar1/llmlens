"""Phase 3: the scorer gives known answers on known flags."""

import json
from datetime import date, datetime, timedelta, timezone

import pytest

from llmlens import config, generate, ingest
from llmlens.detect import detect
from llmlens.evaluate import evaluate, report_markdown
from llmlens.transform import transform
from llmlens.score import SCORE_FILE_NAME, _score, score

T0 = datetime(2026, 11, 1, tzinfo=timezone.utc)
NOW = datetime(2026, 12, 1, tzinfo=timezone.utc)


def at(h: int) -> datetime:
    return T0 + timedelta(hours=h)


def label(h: int) -> str:
    return at(h).strftime("%Y-%m-%dT%H:%M:%SZ")


def incident(i, kind, model, start, end):
    return {"incident_id": i, "type": kind, "model": model, "start_hour": label(start), "end_hour": label(end)}


def flag(h, model, kind):
    return {"hour": at(h), "model": model, "metric": "x", "value": 2.0, "baseline": 1.0, "anomaly_type": kind}


INCIDENTS = [
    incident(1, "latency_spike", "m1", 10, 14),
    incident(2, "error_spike", "m2", 20, 23),
    incident(3, "quality_drop", "m1", 40, 43),
]


def test_known_flags_give_known_scores():
    flags = [
        flag(11, "m1", "latency_spike"),  # match #1, delay 1
        flag(12, "m1", "latency_spike"),  # match #1
        flag(14, "m1", "latency_spike"),  # end_hour is exclusive: false alarm
        flag(12, "m1", "cost_spike"),  # right hour and model, wrong type: false alarm
        flag(20, "m2", "error_spike"),  # match #2, delay 0
        flag(30, "m3", "latency_spike"),  # no incident on m3: false alarm
    ]
    s = _score(INCIDENTS, flags, judged=600, calls={})
    assert [i["detected"] for i in s.incidents] == [True, True, False]
    assert [i["delay_hours"] for i in s.incidents] == [1, 0, None]
    assert s.recall == pytest.approx(2 / 3)
    assert (s.flags, s.true_flags) == (6, 3)
    assert s.precision == pytest.approx(0.5)
    assert len(s.false_alarms) == 3
    assert s.false_alarms_per_1000 == pytest.approx(5.0)
    assert s.recall_by_type() == {"latency_spike": [1, 1], "cost_spike": [0, 0], "error_spike": [1, 1],
                                  "quality_drop": [0, 1]}
    near = {(fa["hour"], fa["anomaly_type"]): fa["nearest_incident"] for fa in s.false_alarms}
    assert near[(at(14), "latency_spike")] == {"incident_id": 1, "type": "latency_spike", "hours_away": 1}
    assert near[(at(12), "cost_spike")]["hours_away"] == 0
    assert near[(at(30), "latency_spike")] is None


def test_no_flags_means_precision_is_not_defined():
    s = _score(INCIDENTS, [], judged=600, calls={})
    assert s.recall == 0.0
    assert s.precision is None
    assert s.false_alarms_per_1000 == 0.0


def test_no_incidents_means_recall_is_not_defined_and_every_flag_is_a_false_alarm():
    s = _score([], [flag(5, "m1", "latency_spike"), flag(6, "m2", "error_spike")], judged=1000, calls={})
    assert s.recall is None
    assert s.true_flags == 0
    assert s.precision == 0.0
    assert len(s.false_alarms) == 2
    assert s.false_alarms_per_1000 == pytest.approx(2.0)


# ---------------------------------------------------------------- end to end on generated data


def run_pipeline(data_dir, strength, seed=42):
    generate.generate(generate.Settings(rows=60_000, days=10, end_date=date(2026, 11, 30), seed=seed,
                                        data_dir=data_dir, incident_strength=strength))
    ingest.ingest(data_dir, NOW)
    transform(data_dir, quiet=True)
    detect(data_dir)
    return score(data_dir)


def test_data_without_incidents_gives_few_false_alarms(tmp_path):
    s = run_pipeline(tmp_path, strength=0.0)
    assert json.loads((tmp_path / config.INCIDENTS_FILE_NAME).read_text()) == []
    assert s.recall is None
    assert s.judged_model_hours > 500
    assert s.false_alarms_per_1000 < 5  # "few or no false alarms", fixed before running
    assert (tmp_path / SCORE_FILE_NAME).exists()


def test_full_strength_incidents_are_found_end_to_end(tmp_path):
    s = run_pipeline(tmp_path, strength=1.0)
    assert len(s.incidents) == 8
    assert s.recall is not None and s.true_flags > 0


def test_evaluate_reports_each_strength_separately(tmp_path):
    runs = evaluate(tmp_path, seeds=[1, 2], strengths=[1.0, 0.0], rows=60_000, days=10)
    assert {(r.seed, r.strength) for r in runs} == {(1, 1.0), (2, 1.0), (1, 0.0), (2, 0.0)}
    assert (tmp_path / "s1-x1.0" / "raw").is_dir() and (tmp_path / "s2-x0.0" / "raw").is_dir()
    report = report_markdown(runs)
    assert "| 0.0 | not defined | n/a (no incidents) |" in report
    assert "## Strength 1.0, per seed" in report and "## Strength 0.0, per seed" in report
    # Running again reuses the data and gives the same scores.
    again = evaluate(tmp_path, seeds=[1, 2], strengths=[1.0, 0.0], rows=60_000, days=10)
    assert [r.score.to_dict() for r in again] == [r.score.to_dict() for r in runs]
