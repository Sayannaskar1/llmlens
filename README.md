# LLMLens

[![CI](https://github.com/Sayannaskar1/llmlens/actions/workflows/ci.yml/badge.svg)](https://github.com/Sayannaskar1/llmlens/actions/workflows/ci.yml)

**A local data pipeline that shows which LLM calls are slow, expensive, failing or getting worse, and when it started.**

> **Status:** complete (phases 1 to 7; phase 8, real traces from Ollama, was not built because it was optional).
> **All data is synthetic.** Every number below comes from a recorded run in [PROGRESS.md](PROGRESS.md).
>
> **CI:** GitHub Actions runs `.github/workflows/ci.yml` on every push. The badge above shows the
> result of the latest run.

**What it shows:** incremental, idempotent ingestion with quarantine and reconciliation; dbt models
and tests published in one transaction; anomaly detection scored against a hidden answer file; the
same clean layer written by DuckDB or by PySpark to Iceberg, with identical results; an Airflow DAG
with retries and a one-transaction backfill; crash tests at every write.

## The problem

Teams that use LLMs often notice trouble late: the bill doubles, replies slow down, or
answers get worse. The evidence is spread across millions of call logs. LLMLens turns
those logs into clean tables, hourly metrics and flagged incidents.

## How it works

```mermaid
flowchart TD
    G[Trace generator<br/>synthetic, seeded] --> R[Raw layer<br/>Parquet by dt= folder, never changed]
    R --> C[Ingest<br/>validate, deduplicate, add cost<br/>DuckDB default, or PySpark to Iceberg]
    C --> Q[Quarantine<br/>bad rows with reasons]
    C --> S[Clean layer + manifest]
    S --> K[Check<br/>recount against raw]
    K --> M[dbt build<br/>6 models, 33 tests, one-transaction publish]
    M --> A[Detect<br/>72-hour baseline per model]
    A --> SC[Score<br/>against the answer file]
    M --> D[Streamlit dashboard]
    A --> D
    AF[Airflow DAG<br/>retries, backfill] -. runs .-> C & K & M & A & SC
```

Details: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)

## About the data

All of the data is **synthetic**, created by a seeded generator. Duplicates, bad rows and
incidents are added on purpose, and the incidents are saved to an answer file. That makes
it possible to measure how well the pipeline catches them. Model names and prices are invented.

## Results

| Measure | Result |
|---|---|
| Rows processed | 1,010,000 synthetic raw rows → 995,000 clean, 5,000 quarantined, 10,000 duplicates removed |
| Ingestion time | 3.6 s for 1,010,000 rows (median of 3, Apple M2) |
| Duplicates left after a forced crash and rerun | 0 (`kill -9` after 26 of 60 files, then rerun; tables identical to a clean run) |
| Incidents detected (recall) | 40/40 at full strength, 40/40 at half strength, 1/40 at quarter strength (synthetic, seeds 7-11, thresholds frozen on seed 42) |
| Flagged hours that were real (precision) | 100% at full and half strength; at quarter strength based on one flag only. 0 false alarms in 10,440 distinct judged model-hours (seeds 7-11). Details: [docs/EVALUATION.md](docs/EVALUATION.md) |
| Spark and DuckDB clean steps compared | Identical on `data/dev`: all 995,000 clean rows (cost bit-identical), 5,000 quarantine rows, 60 manifest rows; same 43 flags and score |
| Spark crash between table writes, then rerun | Identical to an uninterrupted run after a kill at each of the 4 writes (full `data/dev`), 0 duplicate keys |
| Airflow DAG (real scheduler, scratch copy of `data/dev`) | Full run, retry after a failed ingest attempt, rerun and backfill all ended identical to a clean run (0 rows differ, same 43 flags and score); the rerun changed 0 rows in all 11 tables |
| Backfill of 3 damaged days (6 files, 101,031 raw rows) | 2.3 s, one transaction; repaired 33,263 wrong clean rows, 902 quarantine and 11 manifest differences |
| Spark vs DuckDB, 10,100,000 synthetic raw rows | DuckDB 20.2 s, Spark 48.0 s (medians of 3, Apple M2). The bottleneck is the clean_traces MERGE (two ~600 MB shuffles). None of 4 tuning changes beat run-to-run noise; none kept. Details: [benchmarks/RESULTS.md](benchmarks/RESULTS.md) |

Machine used: Apple M2, 16 GB RAM, macOS 26.7.3, Python 3.11

## Dashboard

![LLMLens dashboard](docs/images/dashboard.png)

The dashboard shows, in order:
1. a **synthetic data** banner, and filters for dataset, dates and models;
2. total cost, calls, error rate and p95 latency (p95 calculated from the calls, not from hourly values);
3. hourly charts of cost per call, p95 latency, error rate and quality, with the baseline as a dashed
   line and flagged hours as **red diamonds**;
4. the table of detected anomalies;
5. data quality: rows loaded, duplicates removed, quarantined rows by reason;
6. the evaluation results, shown from [docs/EVALUATION.md](docs/EVALUATION.md), including where
   detection fails.

## Run it

You need a Mac (or Linux) with Python 3.11 or 3.12 and Git. No Docker, no accounts, no paid services.

**1. Get the code and set up Python** (details and troubleshooting in [docs/SETUP.md](docs/SETUP.md)):

```bash
git clone https://github.com/Sayannaskar1/llmlens.git llmlens
cd llmlens
python3.11 -m venv .venv          # or python3.12
source .venv/bin/activate
pip install -r requirements.txt
```

**2. Run the tests** (about 4 minutes with the Spark tests, which need Java 17 or 21 and are skipped
without it; `pytest -m "not spark"` runs the rest in about 1.5 minutes; small generated data only):

```bash
pytest
```

**3. Build the demo dataset and run the pipeline** (about 15 seconds; 1,000,000 synthetic rows, about 190 MB in `data/dev/`):

```bash
python -m llmlens generate    # synthetic raw traces + answer file
python -m llmlens ingest      # validate, quarantine, deduplicate, add cost
python -m llmlens check --expect-clean 995000 --expect-quarantined 5000 --expect-duplicates 10000 --expect-each-reason 500
python -m llmlens transform   # dbt: build models and run their tests (stops here if a test fails)
python -m llmlens detect      # flag unusual hours
python -m llmlens score       # compare flags with the answer file
```

**4. Open the dashboard:**

```bash
streamlit run dashboard.py
```

It opens in your browser at http://localhost:8501. Stop it with Ctrl+C in the terminal.
If Streamlit asks for an email address the first time it runs, press Enter to skip.
The dashboard is reachable only from your own computer and sends no usage statistics
(see `.streamlit/config.toml`).

**Optional: the full evaluation** (20 datasets in `data/eval/`: 2.6 GB after the first build, 3.8 GB
after several rebuilds; a rerun on already generated data took about 70 seconds; the committed results
are in [docs/EVALUATION.md](docs/EVALUATION.md)):

```bash
python -m llmlens evaluate
```

**Optional: the Spark engine** (needs Java 17 or 21; see [docs/SETUP.md](docs/SETUP.md)). It writes the
same clean layer as Iceberg tables, in one Spark batch. Everything after it is unchanged:

```bash
mkdir -p data/dev-spark && cp -R data/dev/raw data/dev/injected_incidents.json data/dev-spark/
python -m llmlens ingest --engine spark --data-dir data/dev-spark
python -m llmlens check --engine spark --data-dir data/dev-spark --expect-clean 995000 --expect-quarantined 5000 --expect-duplicates 10000 --expect-each-reason 500
python -m llmlens transform --engine spark --data-dir data/dev-spark
python -m llmlens detect --data-dir data/dev-spark
```

The first Spark run downloads the Iceberg jar (46 MB, Maven Central) and DuckDB's iceberg extension,
once each, into project folders that Git ignores. `pytest -m "not spark"` skips the slower Spark tests.

**Optional: Airflow** (its own environment, `.venv-airflow`; setup and commands in
[docs/SETUP.md](docs/SETUP.md)). One DAG runs ingest → check → transform → detect → score on
127.0.0.1, with two retries and one run at a time. A backfill rebuilds chosen `dt=` folders from raw
in one transaction, from the command line or as a DAG run:

```bash
python -m llmlens ingest --start-date 2026-11-10 --end-date 2026-11-12   # then transform, detect, score
```

What each command does:
- `generate` writes 1,000,000 synthetic base rows (plus 1% duplicates) for November 2026 into
  `data/dev/raw/dt=YYYY-MM-DD/`, and the answer file `data/dev/injected_incidents.json`. It refuses
  to write into a folder that already holds raw data. Options: `--data-dir`, `--rows`, `--days`,
  `--end-date`, `--seed`, `--incident-strength`.
- `ingest` loads new raw files into `data/dev/llmlens.duckdb`. Running it again loads nothing.
- `check` recounts the database against the raw files and fails if anything does not add up.
- `transform` runs `dbt build` in `dbt/`: it builds the fact, dimension, `hourly_metrics` and
  `daily_cost` tables in a separate `staging` schema and runs 33 dbt tests there. Only if all pass
  are the tables published, all in one transaction, which also removes the old flags (run `detect`
  next). If a test fails, nothing live changes and `detect` never runs. dbt usage statistics are off.
- `detect` and `score` flag unusual hours and score the flags.
- Every command accepts `--data-dir` (default `data/dev`). `ingest`, `check` and `transform` also
  accept `--engine duckdb` (default) or `--engine spark`.

To start again from nothing, delete the `data/` folder yourself (it is not in Git).

## Tech stack

| Part | Tools |
|---|---|
| Language | Python 3.11, SQL |
| Storage | Parquet (raw layer), DuckDB 2.0 (default clean layer and metrics), Apache Iceberg 1.12 (optional clean layer) |
| Processing | DuckDB SQL (default); PySpark 4.1 with Java 21 (optional engine) |
| Modelling and tests | dbt-core 1.12 with dbt-duckdb (6 models, 33 dbt tests); pytest (99 tests in `.venv`; the 10 DAG tests run in `.venv-airflow`) |
| Orchestration | Apache Airflow 3.4.1 (optional; LocalExecutor, SQLite, localhost only) |
| Serving | Streamlit 1.69 |
| CI | GitHub Actions workflow, runs on every push (see the badge for the current result) |

## Limitations

- All data is synthetic, so detection results will not transfer directly to production.
  The detector and the generator were designed together, and the synthetic noise is mild: normal
  hours never came near a threshold. Perfect scores at full strength say more about the data than
  about the detector. The strength test shows the real limit: effects below the thresholds
  (for example latency x1.75 against a x2 rule) are missed.
- The optional phase with real local LLM traces (Ollama) was not built.
- It runs on one laptop. On this machine Spark is slower than DuckDB (48.0 s against 20.2 s for
  10 million rows); Spark's advantage would need several machines, which this project does not use.
  It does not demonstrate cloud or streaming experience.
- Airflow runs as a local demo setup (LocalExecutor, SQLite), not a production deployment. The
  backfill exists for the DuckDB engine only.
- The project was developed locally and published later. CI runs on every push; the badge at the
  top shows the current result.
- The dashboard screenshot was taken in phase 4. Its numbers still match the data; the sidebar now
  also names the clean-layer engine.
- Existing tools such as Langfuse and Arize Phoenix solve this problem in production.
  This project was built to learn the data engineering behind such tools.
