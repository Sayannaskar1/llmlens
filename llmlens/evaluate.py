"""Phase 3: run the whole pipeline on the evaluation datasets and report the results.

For each strength and seed: generate (if not there yet) -> ingest -> transform (dbt) -> detect -> score,
in data/eval/s<seed>-x<strength>/. The thresholds come from config.py and are never changed here.

Strengths are reported separately and never combined into one headline number.
Strength 0.0 has no incidents: recall and precision are "not defined", and every flag is a false alarm.
"""

import logging
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from statistics import median

from llmlens import config
from llmlens.detect import detect, thresholds
from llmlens.generate import Settings, generate
from llmlens.ingest import ingest
from llmlens.score import Score, fmt_pct, score
from llmlens.transform import transform

log = logging.getLogger(__name__)


@dataclass
class Run:
    seed: int
    strength: float
    data_dir: Path
    score: Score


def dataset_dir(eval_dir: Path, seed: int, strength: float) -> Path:
    return eval_dir / f"s{seed}-x{strength}"


def evaluate(eval_dir: Path, seeds: list[int], strengths: list[float], rows: int = config.DEFAULT_ROWS,
             days: int = config.DEFAULT_DAYS,
             end_date: date = date.fromisoformat(config.DEFAULT_END_DATE)) -> list[Run]:
    runs = []
    for strength in strengths:
        for seed in seeds:
            data_dir = dataset_dir(eval_dir, seed, strength)
            log.info("=== seed %d, strength %s: %s", seed, strength, data_dir)
            if not (data_dir / config.RAW_DIR_NAME).exists():
                generate(Settings(rows=rows, days=days, end_date=end_date, seed=seed, data_dir=data_dir,
                                  incident_strength=strength))
            else:
                log.info("Raw data already there; generation is deterministic, so it is reused")
            ingest(data_dir, ingested_at=datetime.now(timezone.utc))
            transform(data_dir, quiet=True)  # raises if a dbt test fails, so detect never runs
            detect(data_dir)
            runs.append(Run(seed, strength, data_dir, score(data_dir)))
    return runs


# ---------------------------------------------------------------- pooling


@dataclass
class Pooled:
    incidents: int
    detected: int
    flags: int
    true_flags: int
    false_alarms: int
    judged: int
    delays: list[int]

    @property
    def recall(self) -> float | None:
        return self.detected / self.incidents if self.incidents else None

    @property
    def precision(self) -> float | None:
        return self.true_flags / self.flags if self.flags else None

    @property
    def per_1000(self) -> float | None:
        return self.false_alarms / self.judged * 1000 if self.judged else None


def pool(scores: list[Score]) -> Pooled:
    return Pooled(
        incidents=sum(len(s.incidents) for s in scores),
        detected=sum(s.detected for s in scores),
        flags=sum(s.flags for s in scores),
        true_flags=sum(s.true_flags for s in scores),
        false_alarms=sum(len(s.false_alarms) for s in scores),
        judged=sum(s.judged_model_hours for s in scores),
        delays=[d for s in scores for d in s.delays],
    )


# ---------------------------------------------------------------- report


def fmt_delays(delays: list[int]) -> str:
    if not delays:
        return "-"
    return f"{sum(delays) / len(delays):.2f} / {median(delays):g} / {max(delays)}"


def fmt_per_1000(value: float | None) -> str:
    return "-" if value is None else f"{value:.2f}"


def table_row(label: str, p: Pooled, no_incidents: bool) -> str:
    recall = "not defined" if no_incidents else f"{fmt_pct(p.recall)} ({p.detected}/{p.incidents})"
    precision = "n/a (no incidents)" if no_incidents else f"{fmt_pct(p.precision)} ({p.true_flags}/{p.flags})"
    return (f"| {label} | {recall} | {precision} | {p.false_alarms} | {p.judged:,} | "
            f"{fmt_per_1000(p.per_1000)} | {fmt_delays(p.delays)} |")


def miss_summary(miss: dict) -> str:
    """The hour that came closest to being flagged, against the threshold."""
    t = miss["type"]
    judged = [h for h in miss["hours"] if h["judged"] and h["value"] is not None and h["baseline"] is not None]
    n_hours = len(miss["hours"])
    if not judged:
        return f"no hour judged ({n_hours} hours in window)"
    if t == "latency_spike":
        best = max(h["value"] / h["baseline"] for h in judged)
        need = f"needs > {config.LATENCY_SPIKE_RATIO:g}x"
        text = f"closest hour {best:.2f}x baseline"
    elif t == "cost_spike":
        best = max(h["value"] / h["baseline"] for h in judged if h["baseline"] > 0)
        need = f"needs > {config.COST_SPIKE_RATIO:g}x"
        text = f"closest hour {best:.2f}x baseline"
    elif t == "error_spike":
        best = max(h["value"] - h["baseline"] for h in judged)
        need = f"needs > +{config.ERROR_SPIKE_DELTA:g}"
        text = f"closest hour {best:+.3f} vs baseline"
    else:
        best = max(h["baseline"] - h["value"] for h in judged)
        need = f"needs a drop > {config.QUALITY_DROP_DELTA:g}"
        text = f"closest hour dropped {best:.3f}"
    return f"{text} ({need}); {len(judged)} of {n_hours} hours judged"


def report_markdown(runs: list[Run]) -> str:
    strengths = sorted({r.strength for r in runs}, reverse=True)
    lines = ["# Evaluation report", "",
             "Synthetic data. Thresholds frozen before any evaluation data existed:", "",
             "| Setting | Value |", "|---|---|"]
    for k, v in {**thresholds(), "baseline_hours": config.BASELINE_HOURS}.items():
        lines.append(f"| {k} | {v} |")

    lines += ["", "## Summary, one row per strength (strengths are never combined)", "",
              "| Strength | Recall | Precision | False alarms | Judged model-hours | False alarms per 1,000 | "
              "Delay h (mean / median / max) |", "|---|---|---|---|---|---|---|"]
    for s in strengths:
        lines.append(table_row(f"{s}", pool([r.score for r in runs if r.strength == s]), s == 0))

    lines += ["", "## Recall by incident type (seeds pooled)", "",
              "| Strength | " + " | ".join(config.INCIDENT_TYPES) + " |",
              "|---|" + "---|" * len(config.INCIDENT_TYPES)]
    for s in strengths:
        if s == 0:
            continue
        totals = {t: [0, 0] for t in config.INCIDENT_TYPES}
        for r in runs:
            if r.strength == s:
                for t, (d, n) in r.score.recall_by_type().items():
                    totals[t][0] += d
                    totals[t][1] += n
        lines.append(f"| {s} | " + " | ".join(f"{d}/{n}" for d, n in totals.values()) + " |")

    for s in strengths:
        lines += ["", f"## Strength {s}, per seed", "",
                  "| Seed | Recall | Precision | False alarms | Judged model-hours | False alarms per 1,000 | "
                  "Delay h (mean / median / max) |", "|---|---|---|---|---|---|---|"]
        chosen = [r for r in runs if r.strength == s]
        for r in sorted(chosen, key=lambda r: r.seed):
            lines.append(table_row(str(r.seed), pool([r.score]), s == 0))
        lines.append(table_row("**combined**", pool([r.score for r in chosen]), s == 0))

    lines += ["", "## Missed incidents", ""]
    any_miss = False
    for s in strengths:
        for r in sorted((r for r in runs if r.strength == s), key=lambda r: r.seed):
            for miss in r.score.misses:
                any_miss = True
                lines.append(f"- strength {s}, seed {r.seed}: #{miss['incident_id']} {miss['type']} on "
                             f"{miss['model']} at {miss['start_hour']}: {miss_summary(miss)}")
    if not any_miss:
        lines.append("None.")

    lines += ["", "## False alarms", ""]
    any_fa = False
    for s in strengths:
        for r in sorted((r for r in runs if r.strength == s), key=lambda r: r.seed):
            for fa in r.score.false_alarms:
                any_fa = True
                near = fa["nearest_incident"]
                where = (f"nearest incident on this model: #{near['incident_id']} {near['type']}, "
                         f"{near['hours_away']} h away") if near else "no incident on this model"
                change = (f"{fa['value'] / fa['baseline']:.2f}x baseline"
                          if fa["anomaly_type"] in ("latency_spike", "cost_spike")
                          else f"{fa['value'] - fa['baseline']:+.3f} vs baseline")
                lines.append(f"- strength {s}, seed {r.seed}: {fa['hour']:%Y-%m-%d %H:00} {fa['model']} "
                             f"{fa['anomaly_type']}: {fa['metric']} {fa['value']:.4g} vs {fa['baseline']:.4g} "
                             f"({change}), {fa['calls']} calls; {where}")
    if not any_fa:
        lines.append("None.")
    return "\n".join(lines) + "\n"
