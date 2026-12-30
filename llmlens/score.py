"""Phase 3: compare the anomalies with the answer file (DATA_SPEC section 8).

This is the only pipeline step allowed to read injected_incidents.json.

- An anomaly row MATCHES an incident when the model and type are the same and the hour is
  inside the incident window (end_hour is exclusive).
- Recall    = incidents with at least one matching flag / incidents   ("not defined" if no incidents)
- Precision = matching flags / all flags                              ("not defined" if no flags)
- Delay     = hours from the incident start to its first matching flag (0 = caught in the first hour)
- False alarms are also reported per 1,000 judged model-hours, because precision alone does not
  show how noisy the detector is.
"""

import json
import logging
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from statistics import median

from llmlens import config
from llmlens.detect import thresholds
from llmlens.ingest import connect, db_path

log = logging.getLogger(__name__)

SCORE_FILE_NAME = "score.json"
METRIC_FOR_TYPE = {"latency_spike": "p95_latency_ms", "cost_spike": "avg_cost_usd",
                   "error_spike": "error_rate", "quality_drop": "avg_quality"}
BASELINE_FOR_TYPE = {"latency_spike": "baseline_latency", "cost_spike": "baseline_cost",
                     "error_spike": "baseline_error", "quality_drop": "baseline_quality"}


class ScoreError(Exception):
    """A problem the owner must fix, such as detect not having run."""


@dataclass
class Score:
    incidents: list[dict]  # each answer-file entry plus detected, delay_hours, matching_flags
    flags: int
    true_flags: int
    judged_model_hours: int
    false_alarms: list[dict] = field(default_factory=list)
    misses: list[dict] = field(default_factory=list)
    thresholds: dict = field(default_factory=dict)

    @property
    def detected(self) -> int:
        return sum(i["detected"] for i in self.incidents)

    @property
    def recall(self) -> float | None:
        return self.detected / len(self.incidents) if self.incidents else None

    @property
    def precision(self) -> float | None:
        return self.true_flags / self.flags if self.flags else None

    @property
    def false_alarms_per_1000(self) -> float | None:
        if not self.judged_model_hours:
            return None
        return len(self.false_alarms) / self.judged_model_hours * 1000

    @property
    def delays(self) -> list[int]:
        return [i["delay_hours"] for i in self.incidents if i["detected"]]

    def recall_by_type(self) -> dict[str, list[int]]:
        """{type: [detected, total]}"""
        out = {t: [0, 0] for t in config.INCIDENT_TYPES}
        for inc in self.incidents:
            out[inc["type"]][1] += 1
            out[inc["type"]][0] += int(inc["detected"])
        return out

    def to_dict(self) -> dict:
        d = asdict(self)
        d.update(recall=self.recall, precision=self.precision, detected=self.detected,
                 false_alarm_count=len(self.false_alarms), false_alarms_per_1000=self.false_alarms_per_1000,
                 delays=self.delays, recall_by_type=self.recall_by_type())
        return d


def parse_hour(text: str) -> datetime:
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def hours_between(a: datetime, b: datetime) -> int:
    return int((b - a).total_seconds() // 3600)


def score(data_dir: Path) -> Score:
    incidents_path = data_dir / config.INCIDENTS_FILE_NAME
    if not incidents_path.exists():
        raise ScoreError(f"No answer file at {incidents_path}. Scoring only works on synthetic data.")
    if not db_path(data_dir).exists():
        raise ScoreError(f"No database in {data_dir}. Run ingest, transform and detect first.")
    incidents = json.loads(incidents_path.read_text())

    con = connect(data_dir, read_only=True)
    try:
        tables = {r[0] for r in con.execute("SELECT table_name FROM information_schema.tables").fetchall()}
        if not {"anomalies", "judged_hours", "hourly_metrics"} <= tables:
            raise ScoreError("Run `python -m llmlens transform` and `python -m llmlens detect` first.")
        flags = [dict(zip(("hour", "model", "metric", "value", "baseline", "anomaly_type"), row))
                 for row in con.execute("SELECT hour, model, metric, value, baseline, anomaly_type "
                                        "FROM anomalies ORDER BY hour, model, metric").fetchall()]
        judged = con.execute("SELECT count(*) FROM judged_hours").fetchone()[0]
        calls = {(h, m): c for h, m, c in con.execute("SELECT hour, model, calls FROM hourly_metrics").fetchall()}
        result = _score(incidents, flags, judged, calls)
        result.misses = [_explain_miss(con, inc) for inc in result.incidents if not inc["detected"]]
    finally:
        con.close()
    result.thresholds = {**thresholds(), "baseline_hours": config.BASELINE_HOURS}
    (data_dir / SCORE_FILE_NAME).write_text(json.dumps(result.to_dict(), indent=2, default=str) + "\n")
    return result


def _score(incidents: list[dict], flags: list[dict], judged: int, calls: dict) -> Score:
    windows = [(inc, parse_hour(inc["start_hour"]), parse_hour(inc["end_hour"])) for inc in incidents]
    matched_flag_ids = set()
    scored = []
    for inc, start, end in windows:
        matching = [i for i, f in enumerate(flags)
                    if f["model"] == inc["model"] and f["anomaly_type"] == inc["type"] and start <= f["hour"] < end]
        matched_flag_ids.update(matching)
        first = min((flags[i]["hour"] for i in matching), default=None)
        scored.append({**inc, "detected": bool(matching), "matching_flags": len(matching),
                       "delay_hours": hours_between(start, first) if first else None})

    false_alarms = []
    for i, f in enumerate(flags):
        if i in matched_flag_ids:
            continue
        nearest = None
        for inc, start, end in windows:
            if inc["model"] != f["model"]:
                continue
            distance = 0 if start <= f["hour"] < end else min(abs(hours_between(start, f["hour"])),
                                                              abs(hours_between(end, f["hour"])) + 1)
            if nearest is None or distance < nearest["hours_away"]:
                nearest = {"incident_id": inc["incident_id"], "type": inc["type"], "hours_away": distance}
        false_alarms.append({**f, "calls": calls.get((f["hour"], f["model"])), "nearest_incident": nearest})

    return Score(incidents=scored, flags=len(flags), true_flags=len(matched_flag_ids),
                 judged_model_hours=judged, false_alarms=false_alarms)


def _explain_miss(con, inc: dict) -> dict:
    """Each hour of a missed incident: its metric, baseline and whether it was judged at all."""
    metric, baseline = METRIC_FOR_TYPE[inc["type"]], BASELINE_FOR_TYPE[inc["type"]]
    rows = con.execute(f"""
        SELECT m.hour, m.calls, m.{metric} AS value, j.{baseline} AS baseline, j.hour IS NOT NULL AS judged
        FROM hourly_metrics m
        LEFT JOIN judged_hours j USING (hour, model)
        WHERE m.model = $model AND m.hour >= $start AND m.hour < $end
        ORDER BY m.hour""", {"model": inc["model"], "start": parse_hour(inc["start_hour"]),
                             "end": parse_hour(inc["end_hour"])}).fetchall()
    hours = [dict(zip(("hour", "calls", "value", "baseline", "judged"), r)) for r in rows]
    return {**inc, "metric": metric, "hours": hours}


# ---------------------------------------------------------------- report text


def fmt_pct(value: float | None) -> str:
    return "not defined" if value is None else f"{value:.1%}"


def describe_change(anomaly_type: str, value, baseline) -> str:
    if value is None or baseline is None:
        return "n/a"
    if anomaly_type in ("latency_spike", "cost_spike"):
        return f"{value / baseline:.2f}x baseline" if baseline else "baseline 0"
    return f"{value - baseline:+.3f} vs baseline"


def report_lines(result: Score) -> list[str]:
    lines = [
        f"Incidents: {len(result.incidents)}, detected: {result.detected}, recall: {fmt_pct(result.recall)}",
        f"Flags: {result.flags}, matching an incident: {result.true_flags}, precision: {fmt_pct(result.precision)}",
        f"False alarms: {len(result.false_alarms)} over {result.judged_model_hours} judged model-hours "
        f"({result.false_alarms_per_1000:.2f} per 1,000)" if result.false_alarms_per_1000 is not None
        else "False alarms: no hours were judged",
    ]
    if result.delays:
        lines.append(f"Detection delay (hours): mean {sum(result.delays) / len(result.delays):.2f}, "
                     f"median {median(result.delays)}, max {max(result.delays)}")
    by_type = result.recall_by_type()
    lines.append("Recall by type: " + ", ".join(f"{t} {d}/{n}" for t, (d, n) in by_type.items() if n))
    for inc in result.incidents:
        status = f"detected, delay {inc['delay_hours']} h, {inc['matching_flags']} flagged hours" \
            if inc["detected"] else "MISSED"
        lines.append(f"  #{inc['incident_id']} {inc['type']:<14} {inc['model']:<13} {inc['start_hour']} : {status}")
    for miss in result.misses:
        lines.append(f"  Missed #{miss['incident_id']} {miss['type']} on {miss['model']}, hour by hour:")
        for h in miss["hours"]:
            judged = "" if h["judged"] else " (not judged)"
            lines.append(f"    {h['hour']:%Y-%m-%d %H:00}  calls {h['calls']:>4}  {miss['metric']} "
                         f"{h['value']}  baseline {h['baseline']}  "
                         f"{describe_change(miss['type'], h['value'], h['baseline'])}{judged}")
    for fa in result.false_alarms:
        near = fa["nearest_incident"]
        where = f"nearest incident on this model: #{near['incident_id']} {near['type']}, {near['hours_away']} h away" \
            if near else "no incident on this model"
        lines.append(f"  False alarm: {fa['hour']:%Y-%m-%d %H:00} {fa['model']} {fa['anomaly_type']}: "
                     f"{fa['metric']} {fa['value']:.4g} vs baseline {fa['baseline']:.4g} "
                     f"({describe_change(fa['anomaly_type'], fa['value'], fa['baseline'])}), "
                     f"{fa['calls']} calls; {where}")
    return lines
