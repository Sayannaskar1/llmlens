# Testing and measuring

## Rules

- Tests use small data (about 5,000 rows) in a temporary folder. Never use `data/dev`.
- 5,000 rows over 30 days gives only a few calls per hour, below the 20-call minimum for detection.
  Phase 3 tests should build their own small tables, or generate fewer days.
- The full suite should stay fast enough to run after every change.
- Tests check results, not internal details.
- Fix random seeds and the ingestion time so results never change between runs.

## Required tests

| Phase | Test | Proves |
|---|---|---|
| 1 | Same seed twice gives equal rows | Reproducible |
| 1 | Counts of duplicates, bad rows and incidents | Test data is what we think it is |
| 1 | Interrupt the generator, rerun, compare with a clean run | No partial raw folder, same rows |
| 1 | Valid rows never mix `ok` with an error type, or `error` with tokens or quality | Generated data is consistent |
| 2 | `raw = clean + quarantined + duplicate` per file | No rows lost silently |
| 2 | Run twice, compare tables | Idempotent |
| 2 | Raise an error just before commit, rerun, compare with a clean run | Crash-safe |
| 2 | Duplicate in the same file and in a later file | Both dedupe paths work |
| 2 | One row per bad-row reason, plus a row with two faults | Rules and their order |
| 2 | NaN, infinity and null in latency and quality | Nulls and NaN cannot slip through |
| 2 | `_tmp/`, `.DS_Store` and stray files next to real raw files | Only `raw/dt=*/*.parquet` is loaded |
| 2 | Change the prices between two loads | Loaded rows keep their cost |
| 2 | Wrong-schema file between two good files | Run stops; earlier files stay loaded |
| 2 | Change a loaded file | Immutability is enforced |
| 3 | Tiny dataset with hand-calculated metrics | Formulas are right |
| 3 | Change a future hour, check earlier flags stay the same | No looking ahead |
| 3 | Gap in the hourly data | Baseline window is 72 hours by time, not 72 rows |
| 3 | Values exactly at and just past each threshold | Rules are strict and correct |
| 3 | Garbage answer file, and no mention of it in detect's code | `detect` cannot see the answers |
| 3 | Default `--incident-strength` matches the phase 1 fingerprint; weaker strengths change only incident rows | Strength option is safe |
| 3 | Data with no incidents | Few or no false alarms |
| 3 | Scoring with known flags, and with none | Scorer is right |
| 4 | Dashboard numbers equal SQL results | Dashboard can be trusted |
| 4 | Headline p95 equals NumPy's percentile over calls, not the average of hourly p95 | p95 is calculated correctly |
| 4 | Page runs headless (Streamlit `AppTest`): normal, no models, no datasets, no metrics, database busy | No error screens |
| 4 | Generated values match a committed fixture on every platform (exact bytes on macOS only) | Generator is reproducible across machines |
| 4 | Tracked files: no personal paths, emails, data or secrets files, nothing over 1 MB | Safe to publish |
| 2 | Regression: NaN latency and NaN quality among normal rows, in a file whose Parquet min/max statistics leave NaN out; the optimizer setting is restored even when staging fails | DuckDB 2.0.1 statistics bug (DECISIONS 52) |
| 5 | dbt tests (unique, not null, accepted values, relationships, totals equal clean_traces) | Model quality |
| 5 | Tiny dataset with hand-calculated metrics, now through dbt | Formulas survived the move |
| 5 | Every dbt `hourly_metrics` row equals the phase 3 table on `data/dev` (decimals within 1e-9) before the old code is removed | Migration is correct |
| 5 | Corrupted row: `transform && detect` stops, and `evaluate` never calls detect | A failing dbt test stops the pipeline |
| 5 | Failing dbt test, real crash (`os._exit`) after 2 of 5 tables copied, and an error while publishing: every live table unchanged | Readers see all old tables or all new ones |
| 5 | Good run replaces all 5 live tables, removes `anomalies` and `judged_hours`, drops `staging`; dashboard then says "run detect" | Publishing is complete and never mixes new metrics with old flags |
| 6 | Spark output equals DuckDB output: clean rows (incl. cost), quarantine, manifest counts, hourly metrics, flags, score (60,000 rows in tests; full `data/dev` recorded in PROGRESS) | Migration is correct |
| 6 | 42 hand-made rows with NULL, NaN, infinity, empty strings and boundaries through both engines | Spark treats edge values like DuckDB |
| 6 | First copy per trace_id by file path then row position, in one batch and across batches; duplicate keys counted after each run | Deduplication without enforced keys |
| 6 | dbt reads a fixed snapshot; dashboard and check read Iceberg quarantine and manifest | The rest of the pipeline works with either engine |
| 6 | Spark ports refused on the LAN address; session and JVM in UTC | Localhost only, no time-zone drift |
| 6 | Schema evolution (add a column) and time travel, read by Spark and DuckDB | Table format features work |
| 6 | Crash (`os._exit`) after each of the 4 table writes, then rerun: same rows and manifest counts as a clean run | Safe without one transaction |
| 7 | The DAG loads with no import errors; one DAG, no examples; task order; 2 retries; one run at a time; each task calls `.venv` python with the right command; settings local only (`tests/test_dag.py`, in `.venv-airflow`) | The DAG is what the docs say |
| 7 | A real in-process Airflow run (`dag.test`) of all five tasks on 5,000 generated rows | The DAG works end to end |
| 7 | Backfill repairs damaged dates and equals a clean run; an undamaged range changes nothing; range by folder, not `ts`; duplicates across the boundary; out-of-order case rejected with nothing changed; crash before COMMIT changes nothing (`tests/test_backfill.py`) | Backfill is safe |
| 7 | Real Airflow runs on a scratch copy: full run, a task failing once then passing on retry, a rerun, a backfill of damaged dates (recorded in PROGRESS) | Retries and backfills work under the real scheduler |

## Measuring performance

1. Record the machine, row count, exact command and versions.
2. Run each version at least 3 times and report the median.
3. Change one thing at a time.
4. Use the same data before and after.
5. Check the output is identical after tuning. A faster wrong answer does not count.
6. Save every result in `PROGRESS.md`, including changes that did not help.

```
improvement % = (before - after) / before * 100
```

## Resume lines

Use a line only after its evidence exists.

| Claim | Evidence needed |
|---|---|
| Processed X million traces | A recorded run with that row count |
| Zero duplicates after a crash | The phase 2 crash test, plus a check on the full dataset |
| Cut Spark time by Y% | Phase 6 benchmark, median of 3 runs |
| Detected N of 40 incidents | `evaluate` on seeds 7 to 11, per strength, with precision and false alarms per 1,000 judged model-hours stated too |

Always say the traces are synthetic.
