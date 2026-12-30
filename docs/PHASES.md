# Phases

Build in order. A phase is finished only when every "Done when" item is true and the owner
approves. Phases 1 to 4 are a complete demo on their own.

## Phase 1: trace generator

**Build:** project skeleton, virtual environment, `config.py`, `seeds/model_prices.csv` and the
`generate` command, following `DATA_SPEC.md` sections 1 to 3.

**Done when**
- [x] `python -m llmlens generate` writes Parquet files by date and the incident file
- [x] The same seed gives the same rows, and a different seed gives different rows
- [x] Duplicates, every bad-row reason and all 8 incidents are present in the expected amounts
- [x] A second run into a folder that already has raw data stops with a clear message
- [x] The owner has seen a sample of rows and a summary of the data
- [x] Tests pass with a small dataset

**Owner learns:** Parquet, partitioning by date, why seeded data is useful.

## Phase 2: ingestion

**Build:** the `ingest` command with validation, quarantine, deduplication, cost and the manifest,
following `ARCHITECTURE.md` "Ingestion design (phase 2)".

**Done when**
- [x] All raw files load, and the reconciliation rule holds for every file
- [x] Running it again loads nothing
- [x] A forced crash midway, then a rerun, gives exactly the same tables as a clean run
      (ignoring `ingested_at`)
- [x] Every bad row is in quarantine with the right reason
- [x] A changed raw file causes a clear failure
- [x] Load time and row count for the default dataset are recorded in `PROGRESS.md`

**Owner learns:** transactions, idempotency, incremental loads, quarantine.

## Phase 3: metrics and anomaly detection

**Build:** the `metrics`, `detect`, `score` and `evaluate` commands, and the generator's
`--incident-strength` option, following `DATA_SPEC.md` sections 3 and 5 to 8.

**Done when**
- [x] Metrics match hand-calculated values on a tiny test dataset
- [x] The baseline never includes the current hour or any later hour
- [x] `detect` does not read the incident file
- [x] `score` prints recall, precision and detection delay
- [x] Thresholds are tuned on seed 42 only and committed before any `data/eval` folder exists
- [x] Final results come from seeds 7 to 11 at strengths 1.0, 0.5, 0.25 and 0.0, per seed and per
      strength, with recall by type, false alarms per 1,000 judged model-hours, every miss and every
      false alarm, and are recorded in `PROGRESS.md`, good or bad

**Owner learns:** window functions, percentiles, precision and recall.

## Phase 4: dashboard, CI and README

**Build:** `dashboard.py`, a GitHub Actions workflow and an updated README.

The dashboard has, in this order:
1. Date and model filters, plus a visible "synthetic data" label
2. Headline numbers: total cost, calls, error rate, p95 latency
3. Line charts over time: cost, p95 latency, error rate, quality
4. A table of detected anomalies
5. Data quality: rows loaded, duplicates removed, quarantined rows by reason

Headline p95 must be calculated from calls. Averaging hourly p95 values is wrong.

**Done when**
- [x] The dashboard opens and its numbers match direct SQL queries
- [x] It handles missing data and empty filters without an error screen
- [ ] CI runs the tests on every push and passes *(open: the workflow runs on every push and the README badge shows the current result; see PROGRESS.md)*
- [x] The README has real results, a screenshot and working run steps
- [x] A fresh clone works by following only the README and `SETUP.md`

**Owner learns:** CI, explaining results. **This is the first version worth sharing.**

## Phase 5: dbt

**Build:** a dbt project using the DuckDB adapter, with the models in `DATA_SPEC.md` section 5.
Move the metric SQL into dbt, then remove the old `metrics` command.

**Done when**
- [x] `dbt build` passes
- [x] Tests cover unique, not null, accepted values and relationships
- [x] dbt `hourly_metrics` matches the phase 3 table before the old code is removed
- [x] `detect`, `score` and the dashboard work from the dbt tables
- [ ] CI runs dbt on a small dataset *(open: the workflow runs on every push and the README badge shows the current result; see PROGRESS.md)*

**Owner learns:** facts and dimensions, dbt tests, lineage.

## Phase 6: PySpark and Iceberg

**First, a compatibility check:** write one small Iceberg table with Spark and read it from DuckDB.
Do not move any logic until this works. See `SETUP.md` for version rules.

**Build:** the clean step in PySpark, writing Iceberg tables, following `ARCHITECTURE.md`
"Ingestion design (phase 6)". Keep the DuckDB version until results match.

**Benchmark:** generate a larger dataset that fits the Mac's memory and disk. Find a real
bottleneck in the Spark UI, change one thing at a time, and record each result. Useful things to
try: shuffle partition count, file sizes, broadcast join for prices, column pruning.
Traffic is uneven across models, so skew can be studied, but do not claim a skew fix unless skew
was actually the bottleneck.

**Done when**
- [x] Spark and DuckDB versions produce the same clean rows
- [x] A crash between table writes, then a rerun, leaves no duplicates or missing rows
- [x] Schema evolution and time travel are each demonstrated once
- [x] Before and after timings are recorded as described in `TESTING.md`
- [x] dbt still builds from the new clean layer

**Owner learns:** partitions, shuffles, the Spark UI, table formats.

It is fine if DuckDB is faster at this size. Report that honestly, because knowing when *not* to
use Spark is a good interview answer.

## Phase 7: Airflow

**Build:** one DAG that calls the existing commands, in its own virtual environment.

**Done when**
- [x] The DAG runs end to end locally
- [x] A task that fails once succeeds on retry, with no duplicate data
- [x] A rerun of a finished run changes nothing
- [x] A backfill is demonstrated: rebuild a chosen date range from raw
- [x] A test confirms the DAG loads without errors

The backfill needs `--start-date` and `--end-date` options on the steps that support it.
Hourly metrics near the range depend on earlier hours, so detection must read 72 hours before it.

**Owner learns:** scheduling, retries, backfills.

## Phase 8 (optional): real traces from Ollama — **not built**

*Not built, because this phase was optional.*

**Build:** a small app that sends prompts to a local Ollama model and writes one Parquet file per
run in the same raw schema, with `source = 'ollama'`. Use a separate data folder.

**Done when**
- [ ] Real traces pass through the unchanged pipeline
- [ ] No prompt or response text is stored
- [ ] `quality_score` is null unless a real scoring method exists
- [ ] The README states how many traces are real
