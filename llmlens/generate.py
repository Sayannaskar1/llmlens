"""Phase 1: write a seeded synthetic dataset of LLM call traces.

How it works, in order:
1. Make a plan with one random generator: rows per hour, the 8 incidents, which rows to break
   and which rows to copy as duplicates.
2. Build each day with its own random generator, seeded from the seed and the day number,
   so a day always comes out the same.
3. Write everything into <data-dir>/_tmp/. Only when every day is finished, move the incident
   file into place, then rename _tmp/raw to raw in one step. An interrupted run therefore never
   leaves a partial raw folder.

The rules are in docs/DATA_SPEC.md section 3.
"""

import json
import logging
import os
import shutil
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from llmlens import config

log = logging.getLogger(__name__)

US_PER_HOUR = 3_600_000_000
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


class GeneratorError(Exception):
    """A problem the owner must fix, such as a data folder that already holds raw data."""


@dataclass(frozen=True)
class Settings:
    rows: int
    days: int
    end_date: date
    seed: int
    data_dir: Path
    incident_strength: float = 1.0  # 1.0 = full effect, 0.0 = no incidents at all

    @property
    def start_date(self) -> date:
        return self.end_date - timedelta(days=self.days - 1)

    @property
    def batch_id(self) -> str:
        batch = f"s{self.seed}-r{self.rows}-d{self.days}-e{self.end_date:%Y%m%d}"
        # Only a non-default strength changes the name, so the default output stays the same.
        return batch if self.incident_strength == 1.0 else f"{batch}-x{self.incident_strength:g}"


@dataclass(frozen=True)
class Incident:
    incident_id: int
    type: str
    model: str
    start: int  # hour number, counted from 00:00 on the first day
    hours: int
    error_type: str | None  # only for error_spike

    @property
    def end(self) -> int:  # exclusive
        return self.start + self.hours


@dataclass(frozen=True)
class Plan:
    hourly_counts: np.ndarray  # base rows in each hour, length days * 24
    incidents: list[Incident]
    bad_index: np.ndarray  # sorted row numbers (over the whole batch) of rows to break
    bad_reason: np.ndarray  # the reason for each row in bad_index
    dup_same_file: np.ndarray  # sorted row numbers copied into the same file
    dup_late_file: np.ndarray  # sorted row numbers copied into the late file


# ---------------------------------------------------------------- the plan


def hourly_weights() -> np.ndarray:
    """Relative traffic for each hour of the day: 1.0 at the peak, NIGHT_TRAFFIC_FACTOR at night."""
    hours = np.arange(24)
    wave = (1 + np.cos(2 * np.pi * (hours - config.PEAK_HOUR_UTC) / 24)) / 2  # 1 at peak, 0 at night
    night = config.NIGHT_TRAFFIC_FACTOR
    return night + (1 - night) * wave


def allocate_rows(rows: int, days: int) -> np.ndarray:
    """Split `rows` over every hour by the daily traffic curve. The counts add up to `rows` exactly."""
    weights = np.tile(hourly_weights(), days)
    exact = rows * weights / weights.sum()
    counts = np.floor(exact).astype(np.int64)
    leftover = rows - int(counts.sum())
    # Give the leftover rows to the hours that lost the most to rounding down.
    order = np.argsort(-(exact - counts), kind="stable")
    counts[order[:leftover]] += 1
    return counts


def place_incidents(rng: np.random.Generator, days: int) -> list[Incident]:
    """Pick model, length and start hour for 2 incidents of each type, following DATA_SPEC rules."""
    total_hours = days * 24
    earliest = config.INCIDENT_EARLIEST_DAY * 24
    if earliest + config.INCIDENT_MAX_HOURS > total_hours:
        raise GeneratorError(f"--days {days} is too short to place incidents after day "
                             f"{config.INCIDENT_EARLIEST_DAY}.")

    models = list(config.MODEL_PROFILES)
    gap = config.INCIDENT_MIN_GAP_HOURS
    placed: list[Incident] = []
    for incident_type in config.INCIDENT_TYPES:
        for _ in range(config.INCIDENTS_PER_TYPE):
            for _attempt in range(10_000):
                model = str(rng.choice(models))
                hours = int(rng.integers(config.INCIDENT_MIN_HOURS, config.INCIDENT_MAX_HOURS + 1))
                start = int(rng.integers(earliest, total_hours - hours + 1))
                clashes = any(
                    other.model == model
                    and start < other.end + gap
                    and other.start < start + hours + gap
                    for other in placed
                )
                if not clashes:
                    break
            else:
                raise GeneratorError(f"Could not place all incidents in {days} days. Use more days.")
            error_type = str(rng.choice(config.ERROR_TYPES)) if incident_type == "error_spike" else None
            placed.append(Incident(0, incident_type, model, start, hours, error_type))

    # Number the incidents in time order.
    placed.sort(key=lambda inc: (inc.start, inc.model))
    return [
        Incident(i, inc.type, inc.model, inc.start, inc.hours, inc.error_type)
        for i, inc in enumerate(placed, start=1)
    ]


def split_evenly(total: int, parts: int) -> list[int]:
    """Split `total` into `parts` counts. Leftovers go to the first parts."""
    base, leftover = divmod(total, parts)
    return [base + (1 if i < leftover else 0) for i in range(parts)]


def make_plan(settings: Settings) -> Plan:
    rng = np.random.default_rng([settings.seed, 0])
    rows = settings.rows

    hourly_counts = allocate_rows(rows, settings.days)
    incidents = place_incidents(rng, settings.days)

    # Bad rows: base rows that get broken, spread evenly over the reasons.
    n_bad = int(rows * config.BAD_ROW_RATE + 0.5)
    reason_counts = split_evenly(n_bad, len(config.BAD_ROW_REASONS))
    reasons = np.repeat(np.array(config.BAD_ROW_REASONS, dtype=object), reason_counts)
    bad_index = rng.choice(rows, size=n_bad, replace=False)
    order = np.argsort(bad_index)
    bad_index, bad_reason = bad_index[order], reasons[order]

    # Duplicates: exact copies of valid rows. Half in the same file, half in a late file.
    n_dup = int(rows * config.DUPLICATE_RATE + 0.5)
    valid_rows = np.setdiff1d(np.arange(rows), bad_index)
    dup_index = rng.choice(valid_rows, size=n_dup, replace=False)
    n_same = n_dup // 2

    return Plan(
        hourly_counts=hourly_counts,
        incidents=incidents,
        bad_index=bad_index,
        bad_reason=bad_reason,
        dup_same_file=np.sort(dup_index[:n_same]),
        dup_late_file=np.sort(dup_index[n_same:]),
    )


# ---------------------------------------------------------------- one day of rows


def lognormal(rng: np.random.Generator, median: np.ndarray, sigma: float) -> np.ndarray:
    return rng.lognormal(mean=np.log(median), sigma=sigma)


def generate_day(settings: Settings, plan: Plan, day: int) -> tuple[pa.Table, pa.Table | None]:
    """Build the main table and the late table (or None) for one day."""
    rng = np.random.default_rng([settings.seed, 1, day])
    counts = plan.hourly_counts[day * 24:(day + 1) * 24]
    first_row = int(plan.hourly_counts[:day * 24].sum())
    n = int(counts.sum())

    # Draw every random number up front, in a fixed order, so the day is always the same.
    ts_offset = rng.integers(0, US_PER_HOUR, size=n)
    models = np.array(list(config.MODEL_PROFILES), dtype=object)
    model = rng.choice(models, size=n, p=[p["share"] for p in config.MODEL_PROFILES.values()])
    features = np.array(list(config.FEATURE_PROFILES), dtype=object)
    feature = rng.choice(features, size=n, p=[p["share"] for p in config.FEATURE_PROFILES.values()])
    error_draw = rng.random(n)
    error_types = np.array(config.ERROR_TYPES, dtype=object)
    normal_error_type = rng.choice(error_types, size=n,
                                   p=[config.ERROR_TYPE_SHARES[t] for t in config.ERROR_TYPES])
    median_prompt = np.array([config.FEATURE_PROFILES[f]["median_prompt"] for f in feature], dtype=float)
    median_completion = np.array([config.FEATURE_PROFILES[f]["median_completion"] for f in feature],
                                 dtype=float)
    prompt_draw = lognormal(rng, median_prompt, config.TOKEN_SIGMA)
    completion_draw = lognormal(rng, median_completion, config.TOKEN_SIGMA)
    model_latency = np.array([config.MODEL_PROFILES[m]["median_latency_ms"] for m in model])
    latency_draw = lognormal(rng, model_latency, config.LATENCY_SIGMA)
    rate_limit_draw = lognormal(rng, np.full(n, config.RATE_LIMIT_MEDIAN_LATENCY_MS), config.LATENCY_SIGMA)
    timeout_draw = config.TIMEOUT_LATENCY_MS + rng.uniform(0, 500, size=n)
    mean_quality = np.array([config.MODEL_PROFILES[m]["mean_quality"] for m in model])
    quality_draw = rng.beta(mean_quality * config.QUALITY_CONCENTRATION,
                            (1 - mean_quality) * config.QUALITY_CONCENTRATION)
    scored_draw = rng.random(n)

    # Timestamps: a random moment inside each row's hour, sorted.
    hour_in_day = np.repeat(np.arange(24), counts)
    day_start_us = int((datetime.combine(settings.start_date + timedelta(days=day), datetime.min.time(),
                                         tzinfo=timezone.utc) - EPOCH).total_seconds()) * 1_000_000
    ts = day_start_us + hour_in_day * US_PER_HOUR + ts_offset
    order = np.argsort(ts, kind="stable")
    ts = ts[order]
    hour = day * 24 + hour_in_day[order]

    # Which rows fall inside an incident. Strength 0 means no incidents at all.
    strength = settings.incident_strength
    in_incident = {t: np.zeros(n, dtype=bool) for t in config.INCIDENT_TYPES}
    spike_error_type = np.full(n, None, dtype=object)
    for inc in (plan.incidents if strength > 0 else []):
        mask = (model == inc.model) & (hour >= inc.start) & (hour < inc.end)
        in_incident[inc.type] |= mask
        if inc.type == "error_spike":
            spike_error_type[mask] = inc.error_type

    # Status and error type.
    # Each effect moves from "no change" (strength 0) to the full effect (strength 1).
    # Written as full * s + none * (1 - s), so strength 1.0 gives exactly the full values.
    spike_rate = config.ERROR_SPIKE_RATE * strength + config.NORMAL_ERROR_RATE * (1 - strength)
    cost_factor = config.COST_SPIKE_FACTOR * strength + 1.0 * (1 - strength)
    latency_factor = config.LATENCY_SPIKE_FACTOR * strength + 1.0 * (1 - strength)
    quality_drop = config.QUALITY_DROP * strength

    error_rate = np.where(in_incident["error_spike"], spike_rate, config.NORMAL_ERROR_RATE)
    is_error = error_draw < error_rate
    is_ok = ~is_error
    error_type = np.where(in_incident["error_spike"], spike_error_type, normal_error_type)
    error_type = np.where(is_error, error_type, None)

    # Tokens. A failed call returns no tokens.
    prompt_tokens = np.maximum(np.rint(prompt_draw), 1).astype(np.int64)
    completion_tokens = np.maximum(np.rint(completion_draw), 1).astype(np.int64)
    cost = in_incident["cost_spike"]
    completion_tokens[cost] = np.rint(completion_tokens[cost] * cost_factor).astype(np.int64)
    completion_tokens[is_error] = 0

    # Latency depends on how the call ended.
    latency = latency_draw.copy()
    latency[in_incident["latency_spike"] & is_ok] *= latency_factor
    latency = np.where(error_type == "timeout", timeout_draw, latency)
    latency = np.where(error_type == "rate_limit", rate_limit_draw, latency)
    latency = np.where(error_type == "server_error", latency_draw * config.SERVER_ERROR_LATENCY_FACTOR,
                       latency)
    latency = np.maximum(np.round(latency, 1), 0.1)

    # Quality: only ok calls that were scored.
    quality = quality_draw.copy()
    quality[in_incident["quality_drop"]] = np.maximum(quality[in_incident["quality_drop"]]
                                                      - quality_drop, 0.0)
    quality = np.round(quality, 3)
    quality_null = is_error | (scored_draw < config.UNSCORED_RATE)

    columns = {
        "trace_id": np.array([f"{settings.batch_id}-{i:09d}" for i in range(first_row, first_row + n)],
                             dtype=object),
        "ts": ts,
        "source": np.full(n, "synthetic", dtype=object),
        "feature": feature,
        "model": model,
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
        "latency_ms": latency,
        "status": np.where(is_error, "error", "ok").astype(object),
        "error_type": error_type,
        "quality_score": quality,
    }
    nulls = {name: np.zeros(n, dtype=bool) for name in ("ts", "prompt_tokens", "completion_tokens",
                                                       "latency_ms", "quality_score")}
    nulls["quality_score"] = quality_null

    # Break the planned bad rows of this day.
    lo, hi = np.searchsorted(plan.bad_index, [first_row, first_row + n])
    for position in range(lo, hi):
        break_row(columns, nulls, int(plan.bad_index[position]) - first_row,
                  str(plan.bad_reason[position]), variant=position)

    base = to_table(columns, nulls)

    # Same-file duplicates: insert the copies at random places in the file.
    same = rows_in_range(plan.dup_same_file, first_row, n)
    sort_keys = np.concatenate([np.arange(n, dtype=float), rng.uniform(0, n, size=len(same))])
    take = np.concatenate([np.arange(n), same])[np.argsort(sort_keys, kind="stable")]
    main = base.take(pa.array(take))

    late_rows = rows_in_range(plan.dup_late_file, first_row, n)
    late = base.take(pa.array(late_rows)) if len(late_rows) else None
    return main, late


def rows_in_range(sorted_rows: np.ndarray, first_row: int, n: int) -> np.ndarray:
    """Row numbers between first_row and first_row + n, as positions inside the day."""
    lo, hi = np.searchsorted(sorted_rows, [first_row, first_row + n])
    return sorted_rows[lo:hi] - first_row


FUTURE_SHIFT_US = int((datetime(config.FUTURE_YEAR, 1, 1) - datetime(2026, 1, 1)).total_seconds()) * 1_000_000


def break_row(columns: dict, nulls: dict, i: int, reason: str, variant: int) -> None:
    """Break row i so that `reason` is the first validation rule it fails.

    `variant` alternates between two (or three) ways of breaking the same rule,
    for example a null value and an empty string.
    """
    alt = variant % 2
    if reason == "missing_trace_id":
        columns["trace_id"][i] = None if alt == 0 else ""
    elif reason == "missing_ts":
        nulls["ts"][i] = True
    elif reason == "future_ts":
        columns["ts"][i] += FUTURE_SHIFT_US
    elif reason == "invalid_source":
        columns["source"][i] = None if alt == 0 else "unknown_source"
    elif reason == "missing_feature":
        columns["feature"][i] = None if alt == 0 else ""
    elif reason == "unknown_model":
        columns["model"][i] = None if alt == 0 else config.UNKNOWN_MODEL_NAME
    elif reason == "invalid_tokens":
        if alt == 0:
            columns["prompt_tokens"][i] = -columns["prompt_tokens"][i]
        else:
            nulls["completion_tokens"][i] = True
    elif reason == "invalid_latency":
        kind = variant % 3
        if kind == 0:
            columns["latency_ms"][i] = 0.0
        elif kind == 1:
            columns["latency_ms"][i] = -columns["latency_ms"][i]
        else:
            nulls["latency_ms"][i] = True
    elif reason == "invalid_status":
        columns["status"][i] = None if alt == 0 else "pending"
    elif reason == "invalid_quality":
        columns["quality_score"][i] = 1.5 if alt == 0 else -0.2
        nulls["quality_score"][i] = False
    else:
        raise ValueError(f"Unknown bad-row reason: {reason}")


def to_table(columns: dict, nulls: dict) -> pa.Table:
    arrays = []
    for field in config.RAW_SCHEMA:
        values = columns[field.name]
        mask = nulls.get(field.name)
        if pa.types.is_string(field.type):
            arrays.append(pa.array(values, type=pa.string()))
        elif pa.types.is_timestamp(field.type):
            arrays.append(pa.array(values, type=pa.int64(), mask=mask).cast(field.type))
        else:
            arrays.append(pa.array(values, type=field.type, mask=mask))
    return pa.Table.from_arrays(arrays, schema=config.RAW_SCHEMA)


# ---------------------------------------------------------------- writing


def _write_day(raw_dir: Path, settings: Settings, day: int, main: pa.Table, late: pa.Table | None) -> None:
    folder = raw_dir / f"dt={settings.start_date + timedelta(days=day):%Y-%m-%d}"
    folder.mkdir(parents=True)
    pq.write_table(main, folder / f"part-{settings.batch_id}-1-main.parquet")
    if late is not None:
        pq.write_table(late, folder / f"part-{settings.batch_id}-2-late.parquet")


def hour_label(settings: Settings, hour: int) -> str:
    start = datetime.combine(settings.start_date, datetime.min.time())
    return (start + timedelta(hours=hour)).strftime("%Y-%m-%dT%H:%M:%SZ")


def incidents_to_json(settings: Settings, incidents: list[Incident]) -> list[dict]:
    """The answer file. Strength 0 has no real incidents, so its list is empty."""
    if settings.incident_strength == 0:
        return []
    records = []
    for inc in incidents:
        record = {
            "incident_id": inc.incident_id,
            "type": inc.type,
            "model": inc.model,
            "start_hour": hour_label(settings, inc.start),
            "end_hour": hour_label(settings, inc.end),
        }
        if inc.error_type is not None:
            record["error_type"] = inc.error_type
        if settings.incident_strength != 1.0:
            record["strength"] = settings.incident_strength
        records.append(record)
    return records


def check_settings(settings: Settings) -> None:
    if settings.rows < 1000:
        raise GeneratorError("--rows must be at least 1000.")
    if settings.days < 1:
        raise GeneratorError("--days must be at least 1.")
    if not 0.0 <= settings.incident_strength <= 1.0:
        raise GeneratorError("--incident-strength must be between 0 and 1.")
    missing = set(config.MODEL_PROFILES) - set(config.load_prices())
    if missing:
        raise GeneratorError(f"No price in {config.PRICES_FILE} for: {sorted(missing)}")


def generate(settings: Settings) -> Plan:
    """Write the whole dataset. Returns the plan, so the caller can report what was added."""
    check_settings(settings)
    data_dir = settings.data_dir
    raw_dir = data_dir / config.RAW_DIR_NAME
    if raw_dir.exists() and any(raw_dir.iterdir()):
        raise GeneratorError(
            f"{raw_dir} already holds raw data. Keep one batch per data folder: "
            f"choose another --data-dir, or delete that folder yourself."
        )

    tmp_dir = data_dir / config.TMP_DIR_NAME
    if tmp_dir.exists():
        log.info("Clearing leftovers of an earlier interrupted run in %s", tmp_dir)
        shutil.rmtree(tmp_dir)
    tmp_raw = tmp_dir / config.RAW_DIR_NAME
    tmp_raw.mkdir(parents=True)

    log.info("Batch %s: %d base rows over %d days (%s to %s), seed %d",
             settings.batch_id, settings.rows, settings.days, settings.start_date, settings.end_date,
             settings.seed)
    plan = make_plan(settings)

    for day in range(settings.days):
        main, late = generate_day(settings, plan, day)
        _write_day(tmp_raw, settings, day, main, late)

    tmp_incidents = tmp_dir / config.INCIDENTS_FILE_NAME
    tmp_incidents.write_text(json.dumps(incidents_to_json(settings, plan.incidents), indent=2) + "\n")

    # Every day is finished. Incident file first, then the whole raw folder in one rename.
    os.replace(tmp_incidents, data_dir / config.INCIDENTS_FILE_NAME)
    os.rename(tmp_raw, raw_dir)
    tmp_dir.rmdir()
    log.info("Wrote %s and %s", raw_dir, data_dir / config.INCIDENTS_FILE_NAME)
    return plan
