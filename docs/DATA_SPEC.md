# Data specification

This file is the source of truth for schemas, rules and formulas.

## 1. Raw trace schema

| Column | Type | Null allowed | Meaning |
|---|---|---|---|
| `trace_id` | string | no | Unique ID of the call |
| `ts` | timestamp (microseconds, UTC) | no | When the call started |
| `source` | string | no | `synthetic` or `ollama` |
| `feature` | string | no | `chat`, `search`, `summary` or `code_help` in synthetic data. Other names are allowed, because apps add new features |
| `model` | string | no | Model name |
| `prompt_tokens` | int64 | no | Tokens sent to the model |
| `completion_tokens` | int64 | no | Tokens returned. Usually 0 for a failed call, but a call can fail midway after returning some tokens, so a value above 0 is allowed |
| `latency_ms` | double | no | Call duration |
| `status` | string | no | `ok` or `error` |
| `error_type` | string | yes | `timeout`, `rate_limit` or `server_error`. Null when ok |
| `quality_score` | double | yes | 0 to 1. Null for failed or unscored calls |

"Null allowed" describes valid data. The Parquet columns themselves are nullable, so that bad
rows can exist and be caught.

## 2. Model prices

`seeds/model_prices.csv`, in USD per 1 million tokens. Names and prices are **invented**.

| model | input_price | output_price |
|---|---|---|
| synth-small | 0.15 | 0.60 |
| synth-medium | 1.00 | 4.00 |
| synth-large | 5.00 | 20.00 |

Ollama models run locally, so their cost is 0 and they need no price row. (Phase 8, which would have written `source = 'ollama'` rows, was not built because it was optional: the rules accept such rows and tests use a few, but no real ones exist.)

## 3. Synthetic data generator

### Settings

| Option | Default |
|---|---|
| `--rows` | 1,000,000 base rows |
| `--days` | 30 |
| `--end-date` | 2026-11-30 (inclusive: the default covers Nov 1 to Nov 30) |
| `--seed` | 42 |
| `--data-dir` | `data/dev` |

The same settings must always produce the same rows. Keep one synthetic batch per data folder.
If the folder already holds raw data, stop with a message instead of mixing batches.

`batch_id` is built from the seed, rows, days and end date, for example `s42-r1000000-d30-e20261130`.
`trace_id` is the `batch_id` plus the row's number in the batch, for example
`s42-r1000000-d30-e20261130-000300006`.

### Files

Each day gets one folder, `raw/dt=YYYY-MM-DD/`, holding:

| File | Contents |
|---|---|
| `part-<batch_id>-1-main.parquet` | The day's base rows (valid and bad) plus same-file duplicates |
| `part-<batch_id>-2-late.parquet` | The day's late duplicates. Written only if the day has any |

The numbers make "main" sort before "late", so a loader that reads files in name order sees
the originals first.

**Writing safely.** The whole dataset is built in `<data-dir>/_tmp/`. Leftovers there from an
interrupted run are deleted at the start. Only when every day is finished is
`injected_incidents.json` moved into place, then `_tmp/raw` is renamed to `raw` in one step.
An interrupted run therefore never leaves a partial `raw/` folder, and a rerun gives the same
rows as an uninterrupted run.

### Normal behaviour

These are starting values. Adjust them if the output looks unrealistic, then update this table.
All values live in `llmlens/config.py`.

| | synth-small | synth-medium | synth-large |
|---|---|---|---|
| Share of calls | 50% | 35% | 15% |
| Median latency (ok calls) | 600 ms | 1,400 ms | 3,000 ms |
| Mean quality | 0.78 | 0.85 | 0.91 |

| | chat | search | summary | code_help |
|---|---|---|---|---|
| Share of calls | 45% | 25% | 15% | 15% |
| Median prompt tokens | 400 | 800 | 3,000 | 700 |
| Median completion tokens | 250 | 150 | 300 | 900 |

- **Traffic** follows a daily curve: highest at 14:00 UTC, lowest at 02:00 UTC, where it is 30%
  of the peak. It is never zero. Base rows are split over the hours by this curve.
- **Tokens and latency** are lognormal around the medians above (spread: sigma 0.5 for tokens,
  0.4 for latency). Token counts are at least 1.
- **Errors.** The normal error rate is 1.5%. Error types: `timeout` 30%, `rate_limit` 40%,
  `server_error` 30%.
- **Failed calls** have `completion_tokens = 0`, no quality score, and a latency that fits the
  error: `timeout` waits 30 to 30.5 seconds, `rate_limit` is rejected quickly (median 50 ms),
  `server_error` fails after about half a normal call.
- **Quality** comes from a beta distribution around the model's mean (concentration 20), so it
  stays between 0 and 1. It is rounded to 3 decimals. 10% of ok calls are unscored (null).

**Valid rows are always consistent:** `status = ok` has no `error_type` and at least 1 completion
token. `status = error` has an `error_type`, 0 completion tokens and no quality score.

### Problems added on purpose

| Problem | Amount | Detail |
|---|---|---|
| Duplicates | 1% extra rows | Exact copies of valid rows. Half in the same file (inserted at a random position), half in the late file for the same date |
| Bad rows | 0.5% of base rows | Base rows broken on purpose, spread evenly over the rules in section 4. Never duplicated |
| Incidents | 8, two of each type | See below |

Bad rows are part of the base rows, and duplicates are extra. Total raw rows are therefore
exactly `--rows` plus the duplicates, about 1.01 times `--rows`.

Counts are rounded to the nearest whole row. When bad rows do not split evenly over the 10
reasons, the extra rows go to the first reasons in section 4's order. Duplicates split with the
smaller half in the same file.

Each reason is broken in two or three ways, in turn:

| Reason | How the row is broken |
|---|---|
| `missing_trace_id` | null, or empty string |
| `missing_ts` | null |
| `future_ts` | moved to the year 2099 |
| `invalid_source` | null, or `unknown_source` |
| `missing_feature` | null, or empty string |
| `unknown_model` | null, or `synth-unknown` (no price) |
| `invalid_tokens` | negative prompt tokens, or null completion tokens |
| `invalid_latency` | 0, negative, or null |
| `invalid_status` | null, or `pending` |
| `invalid_quality` | 1.5, or -0.2 |

### Incidents

| Type | Change while active |
|---|---|
| `latency_spike` | Latency of ok calls multiplied by 4 (failed calls keep the latency that fits their error) |
| `cost_spike` | Completion tokens multiplied by 5 |
| `error_spike` | Error rate raised to 30%. Every error of that model in the window has the incident's one `error_type` |
| `quality_drop` | Quality score lowered by 0.25, not below 0 |

- Each affects one model for 3 to 6 full hours.
- None start in the first 4 days, so a baseline exists.
- For the same model, incidents are at least 24 hours apart (from the end of one to the start of the next).

`injected_incidents.json` holds a list of objects like this. Times are UTC, marked with `Z`.
`error_spike` entries also carry `error_type`:

```json
{"incident_id": 2, "type": "error_spike", "model": "synth-medium",
 "start_hour": "2026-11-14T13:00:00Z", "end_hour": "2026-11-14T18:00:00Z", "error_type": "timeout"}
```

`end_hour` is exclusive. Incidents are numbered in time order. Only the `score` command and tests
may read this file.

### Incident strength

`--incident-strength s` (0 to 1, default 1.0) scales every incident's effect between no change
(`s = 0`) and the full effect above (`s = 1`). Each value is written as `full * s + none * (1 - s)`,
so `s = 1` gives exactly the full values and the default output is byte-for-byte the same as
before the option existed (tested against a fingerprint of the phase 1 output).

| Type | Formula | 1.0 | 0.5 | 0.25 |
|---|---|---|---|---|
| `latency_spike` | latency x (4s + 1(1 - s)) | x4 | x2.5 | x1.75 |
| `cost_spike` | completion tokens x (5s + 1(1 - s)), rounded | x5 | x3 | x2 |
| `error_spike` | error rate 0.30s + 0.015(1 - s) | 30% | 15.75% | 8.6% |
| `quality_drop` | quality - 0.25s | -0.25 | -0.125 | -0.0625 |

Incidents are placed the same way at every strength, and no extra random numbers are drawn, so
only rows inside incident windows change. A strength other than 1.0 adds `-x<s>` to `batch_id` and
a `strength` field to each answer-file entry. **Strength 0.0 means no incidents:** no row is
changed and the answer file is an empty list.

## 4. Validation rules

Check them in this order. The first rule that matches becomes the quarantine reason.

| Order | Reason | Condition |
|---|---|---|
| 1 | `missing_trace_id` | `trace_id` is null or empty |
| 2 | `missing_ts` | `ts` is null |
| 3 | `future_ts` | `ts` is more than 1 day after ingestion time |
| 4 | `invalid_source` | `source` is null or not `synthetic` or `ollama` |
| 5 | `missing_feature` | `feature` is null or empty |
| 6 | `unknown_model` | `model` is null, or `source` is `synthetic` and it has no price |
| 7 | `invalid_tokens` | Either token count is null or negative |
| 8 | `invalid_latency` | `latency_ms` is null, zero or negative |
| 9 | `invalid_status` | `status` is null or not `ok` or `error` |
| 10 | `invalid_quality` | `quality_score` is present but NaN or outside 0 to 1 |
| 11 | `inconsistent_error` | `status` is `ok` but `error_type` is set, or `status` is `error` but `error_type` is null |

Every rule checks for null explicitly. In SQL a comparison with null gives null, which a `CASE`
treats as "no match", so the bad row would pass. `invalid_latency` also rejects NaN and infinity:
in DuckDB NaN counts as larger than every number, so `latency_ms <= 0` is false for NaN.

**Allowed on purpose:** unknown feature names, completion tokens above 0 on a failed call, and
`error_type` values other than the three generated ones. The generator never writes
`inconsistent_error` rows, so rule 11 is tested with hand-made rows.

A bad row stays in the date folder it was generated for, even when its `ts` is missing or wrong.
Generated `future_ts` values must be far ahead (for example, year 2099), so the result does not
depend on the day the pipeline runs. Pass ingestion time in as a parameter so tests can fix it.

**Duplicates:** after validation, keep one row per `trace_id`. If two valid rows share an ID but
differ, keep the one already loaded, or the first by row position in the file.

## 5. Tables

### `clean_traces` (one row per valid call)

All raw columns, plus:

| Column | Meaning |
|---|---|
| `cost_usd` | See section 6. Fixed when the row is loaded, from the prices in `seeds/model_prices.csv` at that moment |
| `source_file` | Raw file it came from |
| `ingested_at` | Load time |

### `quarantine` (one row per bad row)

All raw columns exactly as they arrived, plus `reason`, `source_file`, `row_number` and `ingested_at`.

`source_file` is the path inside `raw/`, for example `dt=2026-11-01/part-<batch_id>-1-main.parquet`,
in all tables. `row_number` is the row's position in the file, starting at 0.

### `ingest_manifest` (one row per loaded file)

`source_file`, `file_hash`, `rows_raw`, `rows_clean`, `rows_quarantined`, `rows_duplicate`, `ingested_at`

### `hourly_metrics` (one row per hour and model)

`hour`, `model`, `calls`, `ok_calls`, `error_rate`, `p95_latency_ms`, `avg_cost_usd`,
`total_cost_usd`, `avg_quality`

### `anomalies` (one row per hour, model and metric)

`hour`, `model`, `metric`, `value`, `baseline`, `anomaly_type`

### Phase 6: the Spark engine (Iceberg tables)

`python -m llmlens ingest --engine spark` writes `clean_traces`, `quarantine`, `ingest_manifest` and
`model_prices` as Iceberg tables (format version 2) in `<data-dir>/warehouse/llmlens/`, with the same
columns and values as the DuckDB tables. `clean_traces` is partitioned by day of `ts` (UTC). Columns
are nullable in Iceberg; the rules and `check` keep the clean rows complete. Unique keys are not
enforced by Iceberg: every Spark run counts duplicate `trace_id`, (`source_file`, `row_number`) and
`source_file` keys and fails if any exist. Rule semantics are identical to section 4, including NULL,
NaN and infinity (tested with hand-made rows against the DuckDB engine).

### Phase 7: backfill

`python -m llmlens ingest --start-date D1 --end-date D2` (DuckDB engine) replaces the rows of the raw
files in folders `dt=D1` to `dt=D2` (inclusive, by folder name, not by `ts`) in `clean_traces`,
`quarantine` and `ingest_manifest`, in one transaction, with the same rules as a normal ingest.
Afterwards those tables equal a clean run. Prices are today's `seeds/model_prices.csv`. Rejected
(nothing changes) if a range file's valid copy of a `trace_id` is kept in `clean_traces` from a later
file outside the range, if a manifest file of the range is missing from raw, or if `D1 > D2`.

### Phase 5 dbt models

| Model | One row per |
|---|---|
| `stg_traces` | Clean trace, with tidy names and types (a view, internal: stays in the `staging` schema) |
| `fct_llm_calls` | LLM call: `hour` and `call_date` in UTC, tokens, latency, status, quality, `cost_usd` |
| `dim_model` | Model seen in calls or in `model_prices`: prices, `is_priced`, `is_local`. Local (Ollama) models have no price and are kept |
| `dim_feature` | Feature name seen in calls, with `is_known` (one of the generator's four). New names are kept |
| `hourly_metrics` | Hour and model, with the same columns and formulas as above |
| `daily_cost` | Day (UTC), model and feature: calls, failed calls, tokens, total cost |

`cost_usd` is copied from `clean_traces` and never recalculated, so a later price change does not
rewrite history. dbt runs with session time zone UTC (checked by a dbt test).

**Publishing.** dbt builds every model into the `staging` schema and runs every test there. Only if
all pass, one transaction replaces `main.fct_llm_calls`, `dim_model`, `dim_feature`, `hourly_metrics`
and `daily_cost` with the staging copies and drops `anomalies` and `judged_hours` (they belong to the
old metrics; run `detect` again). Then the `staging` schema is dropped. DuckDB has no
`ALTER TABLE ... SET SCHEMA`, so the tables are copied, not moved.

dbt tests: `unique` and `not_null` on every key, `accepted_values` for `status` and `source`,
`relationships` from the fact and aggregate tables to both dimensions, a unique (hour, model) and
(day, model, feature) check, and a check that total calls and total cost in `fct_llm_calls`,
`hourly_metrics` and `daily_cost` equal `clean_traces`.

## 6. Metric formulas

```
cost_usd       = (prompt_tokens * input_price + completion_tokens * output_price) / 1,000,000
error_rate     = failed calls / all calls
p95_latency_ms = 95th percentile of latency_ms, ok calls only
avg_cost_usd   = average cost_usd, ok calls only
total_cost_usd = sum of cost_usd, all calls
avg_quality    = average quality_score, ok calls that have a score
```

A failed call still costs its prompt tokens in this project. This is a simplification.

## 7. Anomaly rules

For each model and hour, the **baseline** is the median of the same metric over the previous
72 hours **by time**, not including the current hour: the window is
`RANGE BETWEEN INTERVAL 72 HOURS PRECEDING AND INTERVAL 1 HOUR PRECEDING`. It is not the previous
72 rows, so missing hours do not stretch the window back in time. The median is used because a
short incident barely moves it. NULL metric values are ignored by the median.

Judge an hour only if it has at least 20 calls and at least 24 earlier hours **with data** in the window.

| `anomaly_type` | Metric | Flag when |
|---|---|---|
| `latency_spike` | `p95_latency_ms` | value > 2 x baseline |
| `cost_spike` | `avg_cost_usd` | value > 2 x baseline |
| `error_spike` | `error_rate` | value > baseline + 0.10 |
| `quality_drop` | `avg_quality` | value < baseline - 0.10 |

Comparisons are strict: exactly 2 x baseline is not flagged. A NULL value or baseline never flags.
For local models, whose baseline cost is 0, skip the cost rule.

`p95_latency_ms` uses `quantile_cont` (linear interpolation between the two nearest values, like
NumPy's default). Hours with no calls have no `hourly_metrics` row. A metric with nothing to average
(for example `avg_quality` in an hour without scored ok calls) is NULL, not 0.

**Frozen thresholds.** The values above are in `config.py`. They were tuned on seed 42 only
(`data/dev`, strength 1.0), where they needed no change, and frozen in the threshold-freeze commit before any
evaluation data existed. They must not be changed to improve evaluation results.

`detect` writes two tables: `judged_hours` (every hour that met the conditions above, with its
metrics and baselines) and `anomalies`. It never reads the answer file.

## 8. Scoring

| Measure | Definition |
|---|---|
| Incident recall | Incidents with at least one matching flagged hour / all incidents |
| Hour precision | Flagged hours inside a matching incident / all flagged hours |
| Detection delay | Hours from the incident start to its first matching flag (0 = the first hour) |
| False alarms | Flags that match no incident, as a count and per 1,000 judged model-hours |

A "flagged hour" is one `anomalies` row (hour, model, metric). "Matching" means the same model,
the same type, and an hour inside the incident (`end_hour` is exclusive).
If nothing was flagged, report precision as "not defined", not 100%. If there are no incidents,
report recall as "not defined"; every flag is then a false alarm.

**Tune on one dataset and report on others.** Choose thresholds with seed 42 in `data/dev` at
strength 1.0. Then, without changing the thresholds, run `python -m llmlens evaluate`, which
generates and scores seeds 7 to 11 at incident strengths 1.0, 0.5, 0.25 and 0.0 in
`data/eval/s<seed>-x<strength>/` (40 incidents per strength above 0).

- Report each seed, and each strength combined over its seeds (pooled: total detected / total
  incidents, total matching flags / total flags).
- **Never combine different strengths** into one number. Strength 0.0 (no incidents) is left out of
  recall and precision; it measures false alarms only.
- Break recall down by incident type for each strength.
- List every missed incident with the hour that came closest to the threshold, and every false
  alarm with its value, baseline, calls and nearest incident on the same model.
