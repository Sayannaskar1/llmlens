# Architecture

## Layers

| Layer | Contents | As built |
|---|---|---|
| Raw (bronze) | Traces exactly as received | Parquet files in `raw/dt=YYYY-MM-DD/`, never changed |
| Clean (silver) | Valid, deduplicated traces with cost, quarantine, manifest | DuckDB tables (default), or Iceberg tables written by PySpark (`--engine spark`) |
| Metrics (gold) | Facts, dimensions, hourly and daily metrics | dbt models in DuckDB (phase 5; phase 3 used plain SQL) |
| Detection | Judged hours and flagged anomalies | SQL in DuckDB (`llmlens/sql/detect.sql`) |
| Serving | Charts and incidents | Streamlit, read-only |
| Orchestration | The steps above, in order | Airflow DAG (optional, phase 7), or the same commands by hand |

Each layer is built only from the layer before it. If the clean or metrics layer is damaged,
delete it and rebuild from raw.

## Data flow

1. **Generate.** A seeded script writes Parquet files under `raw/dt=YYYY-MM-DD/`: a `-1-main`
   file and, when the day has late duplicates, a `-2-late` file. It also writes
   `injected_incidents.json`, the answer file. Everything is built in `_tmp/` and moved into
   place only when complete (see `DATA_SPEC.md` section 3).
2. **Ingest.** Find raw files (only `raw/dt=*/*.parquet`, never `_tmp/` or hidden files such as
   `.DS_Store`) that are not yet in `ingest_manifest`. Load them in path order. For each file: validate rows,
   send bad rows to `quarantine`, drop duplicates, add cost, load `clean_traces`. A backfill
   (`--start-date/--end-date`) rebuilds chosen `dt=` folders instead (see "Backfill (phase 7)").
   **Check** then recounts the clean layer against the raw files.
3. **Metrics.** dbt (`python -m llmlens transform`) builds facts, dimensions, `hourly_metrics` and
   `daily_cost` into a `staging` schema and tests them there. Only when every test passes are the
   tables copied into `main` in one transaction, which also removes the old flags. A failing test
   changes nothing live and stops the run before detection.
4. **Detect.** Compare each hour with the previous 72 hours (by time) for the same model. Write
   `judged_hours` and `anomalies`.
5. **Score.** Compare `anomalies` with the answer file. This is the only step allowed to read it.
   `evaluate` runs steps 1 to 5 on every evaluation dataset and writes `data/eval/report.md`.
6. **Serve.** Streamlit opens the database read-only.

## Ingestion design (phase 2)

This is the most important part of the project.

**Incremental.** `ingest_manifest` stores each loaded file's path, SHA-256 hash and row counts.
A file already listed with the same hash is skipped. The same path with a different hash is an
error, because raw files must never change.

**Atomic.** Clean rows, quarantined rows and the manifest row for one file are written in one
transaction. After a crash, the file is either fully loaded or not loaded at all.

**Deduplicated.** `trace_id` is unique in `clean_traces`. Duplicates are removed inside a file
and against rows already loaded.

**Reconciled.** For every file:

```
rows_raw = rows_clean + rows_quarantined + rows_duplicate
```

If this does not hold, the load rolls back and fails with a clear message. Each count is
measured on its own: `rows_raw` from the Parquet metadata, duplicates where they are dropped.
Working out duplicates as `raw - clean - quarantined` would make the check impossible to fail.

**Stops at the first failure.** A changed, unreadable or wrong-schema file stops the run with an
error. Files loaded before it stay loaded. Files after it wait for the next run.

**Prices fixed at load time.** `model_prices` is refreshed from `seeds/model_prices.csv` at the
start of each run. Rows already loaded keep the cost they were given.

**One writer.** DuckDB allows one process to write at a time. The pipeline writes, and the
dashboard uses short read-only connections.

## Ingestion design (phase 6)

Two engines write the same clean layer. **DuckDB is the default**; Spark is chosen with
`--engine spark` and writes Iceberg tables to `<data-dir>/warehouse/llmlens/`. `check`, `transform`
(dbt) and the dashboard read either one: for Spark, DuckDB reads the Iceberg tables with
`iceberg_scan` through views named like the DuckDB tables (`llmlens/clean_layer.py`).

Moving the clean layer to Iceberg changes the crash guarantee. An Iceberg commit is atomic for
**one table**, not across clean, quarantine and manifest. So Spark (`llmlens/spark/ingest.py`):

1. reads **all new files as one batch**, and checks every file (hash, schema) before writing anything
2. applies the same 11 rules in the same order (null first; NaN and infinity checked explicitly)
3. keeps the first valid row per `trace_id` by file path, then row position, and drops trace_ids
   already in `clean_traces`
4. writes `model_prices`, then `MERGE`s clean rows on `trace_id` (insert only new ones), then
   `MERGE`s quarantined rows on (`source_file`, `row_number`), then writes the manifest row **last**
5. counts each file's clean, quarantined and duplicate rows directly from the input and the final
   tables, never as raw - clean - quarantined, and stops before the manifest if they do not add up
6. counts duplicate keys in all three tables after every run (Iceberg does not enforce unique keys)

A crash before step 4's manifest write means the files are processed again, and both merges make
that safe. On a replay the counts come from the input files and the final tables, not from rows
inserted in that attempt, because some rows may already be there.

`row_number` is the row's position in the raw file. Spark reads it from the file
(`_metadata.row_index`, equal to DuckDB's `file_row_number`) and never generates it after a shuffle.

dbt reads the Iceberg tables at **one fixed snapshot** for the whole run: `transform` looks up the
newest snapshot of each table once, before dbt starts, and passes the ids in.

## Failure handling

| Failure | Expected behaviour |
|---|---|
| Crash during a file load | Rerun loads it once, with no duplicates or missing rows |
| Same command run twice | Second run loads nothing and exits successfully |
| Unreadable or wrong-schema file | That file fails with a clear error and the run stops. Files already loaded stay loaded |
| Bad row | Goes to quarantine with a reason. The load continues |
| Raw file changed after loading | Fails loudly |
| Late data | Arrives as a new file in its event-date folder and is loaded. Metrics are then rebuilt |
| A dbt model or test fails | dbt builds and tests in the `staging` schema only. `transform` exits with an error; every live table in `main` is unchanged and `detect` does not run |
| Crash between Spark's Iceberg writes | Files are not in the manifest yet, so the rerun processes them again; both MERGEs skip rows already written. Tested after each of the 4 writes |
| Crash or error during a backfill | One transaction: the old rows of the whole range stay. Tested with `os._exit` before COMMIT |
| Airflow task fails | Retried twice, 30 s apart. Tested with a raw file made unreadable during the first ingest attempt: the retry loaded the rest, result identical to a clean run |
| Crash while publishing dbt tables | Publishing is one DuckDB transaction (copy each table from `staging` to `main`, drop `anomalies` and `judged_hours`, COMMIT). A crash before COMMIT is undone: all old tables stay |
| Generator interrupted | The dataset is built in `_tmp/`, then the incident file and the whole `raw/` folder are moved into place. No partial `raw/` folder ever exists. A rerun clears `_tmp/` and gives the same rows |

## Orchestration (phase 7)

Airflow calls the same commands used by hand. No pipeline logic lives inside the DAG file.

```
ingest -> check -> transform (dbt build) -> detect -> score
```

One DAG, `llmlens_pipeline` (`airflow/dags/llmlens_pipeline.py`). Each task is a `BashOperator` that
runs `python -m llmlens <command> --data-dir <dir>` with the project's `.venv`; Airflow lives in its
own `.venv-airflow`. Values (data folder, backfill dates) reach the shell as environment variables,
never pasted into the command text.

- Two retries, 30 seconds apart. Safe because every step is idempotent: ingest skips files in the
  manifest, a file loads in one transaction, dbt publishes in one transaction, detect rebuilds its tables.
- One run at a time (`max_active_runs=1`), because DuckDB allows one writer. DuckDB engine only.
- `@daily`, `catchup=False`: new raw files are found through the manifest, not by date, so missed
  days need no replay.
- `score` runs only on synthetic data.
- Airflow runs on 127.0.0.1 only (`airflow/airflow.sh`, `airflow/start.sh`); everything it writes
  (database, logs, generated secrets and admin password) stays in `airflow_home/`, ignored by Git.

### Backfill (phase 7)

A backfill rebuilds a range of `dt=` folders from raw: `ingest --start-date D1 --end-date D2`, or a
DAG run with the `start_date` and `end_date` parameters. Files are chosen by folder, not by `ts`, so
a late file is rebuilt with the folder it arrived in. In ONE DuckDB transaction it deletes the
range's clean, quarantine and manifest rows and loads its files again in path order. A failure
(or crash) before COMMIT leaves the old state; every file's schema is checked before anything changes.

Duplicates across the range boundary:

| Copy outside the range | Result |
|---|---|
| In an earlier file (by path), kept in `clean_traces` | Stays kept; copies in the range count as duplicates, as in a clean run |
| In a later file, counted as a duplicate | Stays a duplicate; the copy in the range is loaded again |
| In a later file, **kept** in `clean_traces` (files arrived out of path order) | **Rejected**: nothing changes, and the error names the later files and the `--end-date` that would include them |

Transform and detect always rebuild everything, so hours just after the range get their full
72-hour baseline without extra options.

## Folder structure

As built (phase 8, `ollama_app/`, was not built because it was optional).

```
llmlens/
├── README.md
├── PROGRESS.md               # status and every measured result
├── requirements.txt
├── pytest.ini
├── dashboard.py              # phase 4
├── .streamlit/config.toml    # phase 4, localhost only, no usage statistics
├── llmlens/
│   ├── __main__.py           # command line entry point
│   ├── config.py             # paths, schema, thresholds
│   ├── generate.py           # phase 1
│   ├── summary.py            # phase 1, describes a generated dataset
│   ├── ingest.py             # phase 2
│   ├── check.py              # phase 2, full-dataset checks
│   ├── transform.py          # phase 5, runs `dbt build` (replaced metrics.py)
│   ├── clean_layer.py        # phase 6, reads either engine's clean layer from DuckDB
│   ├── spark/                # phase 6: session.py (Java, jar, localhost, UTC), ingest.py
│   ├── detect.py             # phase 3
│   ├── score.py              # phase 3
│   ├── evaluate.py           # phase 3, runs and reports the evaluation datasets
│   ├── sql_runner.py         # runs multi-statement .sql files
│   ├── dashboard_data.py     # phase 4, every dashboard query
│   └── sql/
├── seeds/model_prices.csv    # phase 1
├── tests/                    # tests/fixtures holds the cross-platform reference data
├── .github/workflows/ci.yml  # phase 4
├── dbt/                      # phase 5: models/staging, models/marts, tests
├── airflow/                  # phase 7: dags/llmlens_pipeline.py, airflow.sh (settings), start.sh, stop.sh
├── constraints/              # phase 7: Airflow's official constraints file (brought in, SHA-256 in SETUP)
├── benchmarks/               # phase 6: Spark benchmark script and RESULTS.md
└── docs/                     # EVALUATION.md holds the phase 3 results
```

Data is kept out of Git, with a separate folder per dataset:

```
data/dev/
├── raw/dt=2026-11-01/part-<batch_id>-1-main.parquet
├── raw/dt=2026-11-01/part-<batch_id>-2-late.parquet
├── _tmp/                     # only while the generator runs
├── injected_incidents.json
├── llmlens.duckdb
└── score.json                # written by score
airflow_home/                 # phase 7, ignored by Git: Airflow's database, logs, generated secrets
data/eval/
├── s7-x1.0/ ... s11-x0.0/    # one folder per seed and incident strength, same layout
└── report.md
```

## How this would scale (for interviews, not to build)

| Local | Production |
|---|---|
| Local Parquet folder | S3 or another object store |
| File-based arrival | Kafka topic of traces, landed in small batches |
| Local Spark | EMR, Dataproc or Databricks |
| Local Iceberg catalog | Glue or a REST catalog |
| DuckDB for metrics | Snowflake, BigQuery, Trino or Spark SQL |
| Local Airflow | Managed Airflow |
