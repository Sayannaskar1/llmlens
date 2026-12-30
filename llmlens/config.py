"""Settings shared by every pipeline step: paths, the raw schema and generator values.

The generator values are documented in docs/DATA_SPEC.md section 3. Change them in both places.
"""

import csv
from pathlib import Path

import pyarrow as pa

# ---------------------------------------------------------------- paths

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DATA_DIR = Path("data/dev")
PRICES_FILE = PROJECT_ROOT / "seeds" / "model_prices.csv"

RAW_DIR_NAME = "raw"
TMP_DIR_NAME = "_tmp"
INCIDENTS_FILE_NAME = "injected_incidents.json"

# ---------------------------------------------------------------- raw schema (DATA_SPEC section 1)

RAW_SCHEMA = pa.schema(
    [
        ("trace_id", pa.string()),
        ("ts", pa.timestamp("us", tz="UTC")),
        ("source", pa.string()),
        ("feature", pa.string()),
        ("model", pa.string()),
        ("prompt_tokens", pa.int64()),
        ("completion_tokens", pa.int64()),
        ("latency_ms", pa.float64()),
        ("status", pa.string()),
        ("error_type", pa.string()),
        ("quality_score", pa.float64()),
    ]
)

SOURCES = ("synthetic", "ollama")
STATUSES = ("ok", "error")
ERROR_TYPES = ("timeout", "rate_limit", "server_error")
FEATURES = ("chat", "search", "summary", "code_help")

# ---------------------------------------------------------------- generator defaults

DEFAULT_ROWS = 1_000_000
DEFAULT_DAYS = 30
DEFAULT_END_DATE = "2026-11-30"  # inclusive: 30 days ending here are Nov 1 to Nov 30
DEFAULT_SEED = 42

# ---------------------------------------------------------------- normal behaviour (DATA_SPEC section 3)

# share of calls, median latency of ok calls (ms), mean quality score
MODEL_PROFILES = {
    "synth-small": {"share": 0.50, "median_latency_ms": 600.0, "mean_quality": 0.78},
    "synth-medium": {"share": 0.35, "median_latency_ms": 1400.0, "mean_quality": 0.85},
    "synth-large": {"share": 0.15, "median_latency_ms": 3000.0, "mean_quality": 0.91},
}

# share of calls, median prompt tokens, median completion tokens
FEATURE_PROFILES = {
    "chat": {"share": 0.45, "median_prompt": 400, "median_completion": 250},
    "search": {"share": 0.25, "median_prompt": 800, "median_completion": 150},
    "summary": {"share": 0.15, "median_prompt": 3000, "median_completion": 300},
    "code_help": {"share": 0.15, "median_prompt": 700, "median_completion": 900},
}

TOKEN_SIGMA = 0.5  # lognormal spread of token counts
LATENCY_SIGMA = 0.4  # lognormal spread of latency

# Traffic by hour of day (UTC): lowest at 02:00, highest at 14:00.
NIGHT_TRAFFIC_FACTOR = 0.3  # the quietest hour has 30% of the busiest hour's traffic
PEAK_HOUR_UTC = 14

NORMAL_ERROR_RATE = 0.015
ERROR_TYPE_SHARES = {"timeout": 0.30, "rate_limit": 0.40, "server_error": 0.30}
TIMEOUT_LATENCY_MS = 30_000.0  # a timed-out call waits 30 to 30.5 seconds
RATE_LIMIT_MEDIAN_LATENCY_MS = 50.0  # rejected quickly
SERVER_ERROR_LATENCY_FACTOR = 0.5  # fails halfway through a normal call

UNSCORED_RATE = 0.10  # share of ok calls with no quality score
QUALITY_CONCENTRATION = 20.0  # beta distribution: higher means scores closer to the mean

# ---------------------------------------------------------------- problems added on purpose

DUPLICATE_RATE = 0.01  # extra rows, as a share of base rows
BAD_ROW_RATE = 0.005  # share of base rows that are broken

INCIDENT_TYPES = ("latency_spike", "cost_spike", "error_spike", "quality_drop")
INCIDENTS_PER_TYPE = 2
INCIDENT_MIN_HOURS = 3
INCIDENT_MAX_HOURS = 6
INCIDENT_EARLIEST_DAY = 4  # no incident starts in the first 4 days
INCIDENT_MIN_GAP_HOURS = 24  # between incidents on the same model

LATENCY_SPIKE_FACTOR = 4.0
COST_SPIKE_FACTOR = 5
ERROR_SPIKE_RATE = 0.30
QUALITY_DROP = 0.25

# Validation rules in order (DATA_SPEC section 4). The generator breaks rows with these reasons.
BAD_ROW_REASONS = (
    "missing_trace_id",
    "missing_ts",
    "future_ts",
    "invalid_source",
    "missing_feature",
    "unknown_model",
    "invalid_tokens",
    "invalid_latency",
    "invalid_status",
    "invalid_quality",
)
FUTURE_YEAR = 2099
UNKNOWN_MODEL_NAME = "synth-unknown"


def load_prices(path: Path = PRICES_FILE) -> dict[str, tuple[float, float]]:
    """Return {model: (input_price, output_price)} in USD per 1 million tokens."""
    with open(path, newline="") as f:
        return {
            row["model"]: (float(row["input_price"]), float(row["output_price"]))
            for row in csv.DictReader(f)
        }

# ---------------------------------------------------------------- anomaly detection (DATA_SPEC section 7)
# Tuned on seed 42 only (data/dev, strength 1.0). Frozen before any evaluation data existed.
# Do not change after the freeze commit: see docs/DECISIONS.md.

BASELINE_HOURS = 72  # the baseline is the median of the previous 72 hours BY TIME
MIN_CALLS_TO_JUDGE = 20  # an hour with fewer calls is not judged
MIN_EARLIER_HOURS = 24  # hours with data needed inside the baseline window

LATENCY_SPIKE_RATIO = 2.0  # flag when p95 latency > ratio x baseline
COST_SPIKE_RATIO = 2.0  # flag when average cost > ratio x baseline (skipped if baseline is 0)
ERROR_SPIKE_DELTA = 0.10  # flag when error rate > baseline + delta
QUALITY_DROP_DELTA = 0.10  # flag when average quality < baseline - delta

# ---------------------------------------------------------------- evaluation (DATA_SPEC section 8)

EVAL_DIR = Path("data/eval")
EVAL_SEEDS = (7, 8, 9, 10, 11)
EVAL_STRENGTHS = (1.0, 0.5, 0.25, 0.0)
